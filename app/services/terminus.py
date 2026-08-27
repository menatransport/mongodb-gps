"""TERMINUS (be-analytics.onrender.com) driving-distance API client and document mapping.

Endpoints used (Swagger ที่ /docs, raw schema ที่ /openapi.json):
    GET  /drivingdistance/platenumber  — รายชื่อทะเบียนทั้งหมด (ต้องดึงก่อนเสมอ)
    POST /drivingdistance/filter       — ดึงรายการ driving-distance ด้วยรายชื่อทะเบียนที่ได้มา

Auth: header ``x-token`` ทุก request (ไม่มี login แยกต่างหากแบบ SONGDEE/HINO — เหมือน DTC
ที่แนบ token ไปกับ body ตรงๆ ต่างกันแค่ terminus ใช้ header แทน)

API นี้รวมหลาย GPS vendor ไว้ใน response เดียวกัน (ฟิลด์ ``gps_vendor``) — เราต้องการเฉพาะแถวที่
``gps_vendor`` เป็น "terminus" เท่านั้น การกรองทำที่ ``get_daily_distance()`` ด้านล่าง (client
layer) ไม่ใช่ที่ ingest เพื่อให้ ``ingest_terminus_day`` เห็นแต่ข้อมูลที่ใช้ได้จริงตั้งแต่ต้น
เหมือนที่ ``DtcClient.get_daily_report`` กรองด้วย ``report_date`` ให้เสร็จก่อนส่งออกจาก client
"""

import logging
import time
from datetime import date
from typing import Any

import requests

from app.config import settings
from app.services.vehicle_master import MASTER_FIELDS, VehicleMasterLookup
from app.utils.dates import date_key, month_key, to_bson_datetime
from app.utils.plate import is_normalized, normalize_plate

log = logging.getLogger(__name__)

SOURCE = "terminus"

# gps_vendor ที่ API คืนมาอาจมีตัวพิมพ์/ช่องว่างต่างกัน — เทียบแบบ trim + lower เสมอ
_VENDOR_TERMINUS = "terminus"


class TerminusError(RuntimeError):
    """Raised when the TERMINUS web service fails after retries."""


def _to_number(value: Any) -> float | int:
    if value is None or value == "":
        return 0
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0
    return int(number) if number.is_integer() else number


class TerminusClient:
    def __init__(
        self,
        base_url: str | None = None,
        api_token: str | None = None,
        timeout: int | None = None,
        retries: int | None = None,
    ) -> None:
        self.base_url = (base_url or settings.TERMINUS_BASE_URL).rstrip("/")
        self.api_token = api_token or settings.TERMINUS_API_TOKEN
        self.timeout = timeout or settings.TERMINUS_TIMEOUT
        self.retries = retries or settings.TERMINUS_RETRIES
        self.session = requests.Session()

    # ------------------------------------------------------------------ http
    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        last_error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            try:
                response = self.session.request(
                    method,
                    f"{self.base_url}{path}",
                    headers={"x-token": self.api_token},
                    timeout=self.timeout,
                    **kwargs,
                )
                # ยืนยันจากการยิงจริง: /drivingdistance/filter ตอบ 404
                # {"detail": "No matching records found"} เมื่อวันนั้นไม่มีข้อมูลเลย — ไม่ใช่
                # error จริง (endpoint/token ยังใช้ได้ปกติ) จึงถือเป็นผลลัพธ์ว่างแทนที่จะ retry/raise
                if response.status_code == 404:
                    return []
                response.raise_for_status()
                return response.json()
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                wait = 2**attempt
                log.warning(
                    "TERMINUS %s %s attempt %s/%s failed: %s — retrying in %ss",
                    method,
                    path,
                    attempt,
                    self.retries,
                    exc,
                    wait,
                )
                if attempt < self.retries:
                    time.sleep(wait)
                continue
        raise TerminusError(f"{path} failed after {self.retries} attempts") from last_error

    # --------------------------------------------------------------- service
    @staticmethod
    def _extract_list(payload: Any) -> list:
        """ปลดห่อ response ที่อาจเป็น list ตรงๆ หรือ dict ที่หุ้มไว้ด้วย ``data``/``items``/``plates``.

        ยืนยันจาก response จริง: ``/drivingdistance/platenumber`` คืน
        ``{"count": int, "plates": [...]}`` — ไม่ใช่ bare list ตามที่ OpenAPI ไม่ได้ระบุไว้
        """
        if isinstance(payload, list):
            return payload
        if isinstance(payload, dict):
            for key in ("data", "items", "plates"):
                if key in payload:
                    return TerminusClient._extract_list(payload[key])
        return []

    def get_plate_numbers(self) -> list[str]:
        """GET /drivingdistance/platenumber — schema ไม่ได้ระบุไว้ใน OpenAPI (``{}``)
        จึงต้องกันไว้ทุกรูปแบบที่เป็นไปได้: bare ``list[str]``, ``list[dict]`` (คีย์
        ``plate_number``/``plate``), หรือ dict ที่หุ้มด้วย ``data``/``items``/``plates``
        (รูปแบบจริงที่ยืนยันแล้วคือ ``{"count": int, "plates": [...]}``).
        """
        payload = self._request("GET", "/drivingdistance/platenumber")
        rows = self._extract_list(payload)

        plates: list[str] = []
        for row in rows:
            if isinstance(row, str):
                plates.append(row)
            elif isinstance(row, dict):
                plate = row.get("plate_number") or row.get("plate")
                if plate:
                    plates.append(str(plate))
        return plates

    def get_driving_distance(
        self,
        plate_numbers: list[str] | None,
        start_at: str | None = None,
        end_at: str | None = None,
        limit: int | None = None,
    ) -> list[dict]:
        """POST /drivingdistance/filter — ไม่กรอง ``gps_vendor`` ที่นี่ (raw response)."""
        body = {
            "plate_number": plate_numbers or None,
            "start_at": start_at,
            "end_at": end_at,
            "limit": limit or 500,
        }
        payload = self._request("POST", "/drivingdistance/filter", json=body)
        return self._extract_list(payload)

    def get_daily_distance(self, day: date, plate_numbers: list[str]) -> list[dict]:
        """Driving-distance ของ 1 วัน กรองเฉพาะ ``gps_vendor == "terminus"`` แล้ว.

        ``limit`` ตั้งสูงกว่าจำนวนทะเบียน 2 เท่า (อย่างน้อย 5000) เพราะ response รวมหลาย
        vendor ปนกันมาในคำขอเดียว — ถ้าใช้ default 500 ของ API อาจโดนตัดข้อมูลวันเดียวทิ้งไป
        ทั้งที่ยังไม่ครบทุก vendor
        """
        target = day.isoformat()
        limit = max(len(plate_numbers) * 2, 5000)
        rows = self.get_driving_distance(plate_numbers, start_at=target, end_at=target, limit=limit)
        return [
            row for row in rows
            if str(row.get("gps_vendor") or "").strip().lower() == _VENDOR_TERMINUS
        ]

    def get_range_distance(
        self, start_day: date, end_day: date, plate_numbers: list[str]
    ) -> list[dict]:
        """Driving-distance ของ ``start_day..end_day`` (inclusive) กรอง gps_vendor="terminus" แล้ว.

        ``/drivingdistance/filter`` รับช่วงวันที่กว้างได้ในคำขอเดียว (เหมือน DTC
        getSummaryTripReport) — ใช้เมธอดนี้สำหรับ backfill หลายวัน/หลายเดือนเพื่อลดจำนวนครั้ง
        ที่ยิง API แทนการวน ``get_daily_distance`` ทีละวัน แต่ละแถวที่คืนมามี ``date`` ติดมา
        ด้วยอยู่แล้ว ผู้เรียก (``ingest_terminus_range``) จึงกลุ่มตามวันได้เองในเครื่อง
        """
        days_span = (end_day - start_day).days + 1
        # response รวมทุก vendor ปนกันมา (ยืนยันจากข้อมูลจริงมี 3 vendor: terminus/dtc/thaitracking)
        # จึงตั้ง limit ตามจำนวนทะเบียน x จำนวนวัน x 4 กันตัดข้อมูลทิ้งกลางช่วง backfill ยาวๆ
        limit = max(len(plate_numbers) * days_span * 4, 5000)
        rows = self.get_driving_distance(
            plate_numbers,
            start_at=start_day.isoformat(),
            end_at=end_day.isoformat(),
            limit=limit,
        )
        return [
            row for row in rows
            if str(row.get("gps_vendor") or "").strip().lower() == _VENDOR_TERMINUS
        ]


# --------------------------------------------------------------------- mapping
# ลำดับฟิลด์ในทุก document จัดกลุ่มตามชนิดข้อมูล: text → number → date
# (ingest เขียนทับทั้ง document ทุกครั้ง ลำดับนี้จึงคงอยู่จริงใน MongoDB — เหมือน dtc.py)


def map_distance(record: dict, day: date, master: VehicleMasterLookup | None = None) -> dict:
    """Raw ``DrivingDistanceOut`` row (ที่ผ่านการกรอง gps_vendor แล้ว) -> ``distance_terminus`` document."""
    plate = normalize_plate(record.get("plate_number"))
    vehicle = master.get(plate) if master else {f: None for f in MASTER_FIELDS}

    document = {
        "vehicle_no": plate,
        "branch": vehicle["branch"],
        "brand": vehicle["brand"],
        "fleet": vehicle["fleet"],
        "plant": vehicle["plant"],
        "truck_number": record.get("truck_number"),
        # เก็บค่า gps_vendor ดิบไว้ด้วยแม้กรองมาแล้วว่าเป็น terminus — เผื่อตรวจสอบภายหลังว่า
        # ตัวพิมพ์/รูปแบบจริงจาก API เป็นอย่างไร (audit)
        "gps_vendor": record.get("gps_vendor"),
        "date_key": date_key(day),
        "etl_months": month_key(day),
        "source": SOURCE,
        # ใช้ภายในตอน ingest เพื่อนับทะเบียนที่แปลงไม่สำเร็จ — ถูก pop ทิ้งก่อนเขียนลง DB
        "plate_normalized": is_normalized(plate),
    }
    # --- number ---
    document.update({"distance_km": _to_number(record.get("distance"))})
    # --- date ---
    document.update({"date": to_bson_datetime(day)})
    return document
