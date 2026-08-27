"""BESTTECH (bestgeosystem.com) — GPS ของรถโม่ปูน/คอนกรีต — API client และ document mapping.

Endpoints used
    POST {BESTTECH_BASE_URL}/concrete_vehicle_daily   — สรุปรอบวิ่งรถ (engine-cycle) รายวัน
    POST {BESTTECH_BASE_URL}/concrete_do              — ใบส่งคอนกรีตแต่ละใบ (delivery order)

Auth (ไม่มีเอกสารยืนยันจากผู้ให้บริการ — ยืนยันจากการยิงจริงเท่านั้น):
    header ``Authorization: Bearer <BESTTECH_API>`` — ลอง header ``apikey`` ตรงๆ ก่อนแล้วได้
    ``error.TokenNotFound`` กลับมา ("User token not found. Please re-login again.") จึงสรุปว่า
    ต้องเป็นรูปแบบ Bearer token เท่านั้น ทุก response หุ้มด้วย envelope ``{info, what}`` เมื่อสำเร็จ
    หรือ ``{error_code, msg, what: "error"}`` เมื่อล้มเหลว

``concrete_vehicle_daily`` คืนข้อมูลเป็น "1 แถวต่อ 1 รอบสตาร์ทเครื่อง (engine cycle)" ไม่ใช่ 1
แถวต่อคันต่อวัน — รถ 1 คันในวันเดียวอาจมีได้หลายแถว (ยืนยันจากข้อมูลจริง เช่นรถบางคันมี 4 รอบ/วัน)
``_aggregate_vehicle_daily`` ด้านล่างจึงรวมทุกรอบของคันเดียวกันในวันเดียวกันให้เหลือ 1 record
ก่อนแปลงเป็น document — เหมือนแนวทางของ ``dtc.get_daily_report``/``hino.get_driving_report``

ฟิลด์ ``vehicle_no`` ของทั้งสอง endpoint คนละรูปแบบกัน:
    - concrete_vehicle_daily: "ME001 (71-1569 สบ.)"  — มีทะเบียนติดมาด้วยในวงเล็บ
    - concrete_do:            "ME096"                — โค้ดภายในเปล่าๆ ไม่มีทะเบียน
ดังนั้น ``ingest_besttech_day`` (app/services/ingest.py) จะดึง concrete_vehicle_daily ก่อนเสมอ
เพื่อสร้างแผนที่ "โค้ด -> ทะเบียนดิบ" แล้วส่งต่อให้ตอน map ข้อมูล concrete_do ผูกทะเบียนให้

ฟิลด์เวลาแบบ "HH:MM" (on_duration/on_idle/on_run/off_duration ของ concrete_vehicle_daily) แปลง
เป็นนาทีด้วย ``_duration_minutes`` — ส่วน ``off_duration`` ความหมายที่แน่ชัดไม่มีเอกสารยืนยัน
(ดูเหมือนจะเป็นช่วงเครื่องดับก่อนรอบถัดไป ไม่ใช่ตลอด 24 ชม.) เก็บผลรวมไว้ตามที่ต้นทางส่งมาเฉยๆ
"""

import logging
import re
import time
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

import requests

from app.config import settings
from app.services.vehicle_master import MASTER_FIELDS, VehicleMasterLookup
from app.utils.dates import date_key, month_key, to_bson_datetime
from app.utils.plate import is_normalized, normalize_plate

log = logging.getLogger(__name__)

SOURCE = "besttech"

_TZ = ZoneInfo(settings.TIMEZONE)

# "ME001 (71-1569 สบ.)" -> ("ME001", "71-1569 สบ.")
_VEHICLE_NO_RE = re.compile(r"^(\S+)\s*\((.*)\)\s*$")


class BesttechError(RuntimeError):
    """Raised when the BESTTECH web service fails or answers with an error envelope."""


def _to_number(value: Any) -> float | int:
    if value is None or value == "":
        return 0
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0
    return int(number) if number.is_integer() else number


def _round2(value: Any) -> float | int:
    """ปัดเศษระยะทาง (กม.) เป็นทศนิยม 2 ตำแหน่ง — กันเลขทศนิยมยาวจากการบวกสะสม (float)."""
    number = _to_number(value)
    return round(number, 2)


def _duration_minutes(value: Any) -> int:
    """``"HH:MM"`` -> นาที; ค่าว่าง/None -> 0."""
    if not value:
        return 0
    text = str(value).strip()
    if not text:
        return 0
    if ":" not in text:
        return int(_to_number(text))
    try:
        hours, minutes = text.split(":", 1)
        return int(hours) * 60 + int(minutes)
    except ValueError:
        return 0


def _to_datetime(value: Any) -> datetime | None:
    """``"YYYY-MM-DD HH:MM:SS"`` (เวลาท้องถิ่น Asia/Bangkok) -> datetime tz-aware."""
    if not value:
        return None
    try:
        naive = datetime.strptime(str(value).strip(), "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None
    return naive.replace(tzinfo=_TZ)


def _split_vehicle_no(raw: str | None) -> tuple[str | None, str | None]:
    if not raw:
        return None, None
    text = raw.strip()
    match = _VEHICLE_NO_RE.match(text)
    if not match:
        return text, None
    return match.group(1), match.group(2)


def _aggregate_vehicle_daily(rows: list[dict]) -> tuple[list[dict], dict[str, str]]:
    """รวมหลายแถว (engine cycle) ของคันเดียวกันในวันเดียวกันให้เหลือ 1 record ต่อคัน.

    คืนค่าคู่กับ ``plate_by_code`` (โค้ดรถ -> ทะเบียนดิบ) ไว้ให้ ``ingest_besttech_day`` ใช้ผูก
    ทะเบียนให้ concrete_do ต่อ (endpoint นั้นไม่มีทะเบียนติดมาด้วย มีแต่โค้ดรถเปล่าๆ)
    """
    groups: dict[str, list[dict]] = {}
    plate_by_code: dict[str, str] = {}

    for row in rows:
        code, plate_raw = _split_vehicle_no(row.get("vehicle_no"))
        if not code:
            continue
        groups.setdefault(code, []).append(row)
        if plate_raw:
            plate_by_code[code] = plate_raw

    aggregated: list[dict] = []
    for code, segments in groups.items():
        ordered = sorted(segments, key=lambda r: r.get("begin_time") or "")
        first_driver_code = next((s.get("driver_code") for s in ordered if s.get("driver_code")), None)
        first_driver_name = next((s.get("driver_name") for s in ordered if s.get("driver_name")), None)
        aggregated.append(
            {
                "vehicle_code": code,
                "plate_raw": plate_by_code.get(code),
                "distance": sum(_to_number(s.get("distance")) for s in ordered),
                "volume": sum(_to_number(s.get("volume")) for s in ordered),
                "number_of_job": sum(_to_number(s.get("number_of_job")) for s in ordered),
                "start_mileage": ordered[0].get("start_mileage"),
                "end_mileage": ordered[-1].get("end_mileage"),
                "on_duration": sum(_duration_minutes(s.get("on_duration")) for s in ordered),
                "on_idle": sum(_duration_minutes(s.get("on_idle")) for s in ordered),
                "on_run": sum(_duration_minutes(s.get("on_run")) for s in ordered),
                "off_duration": sum(_duration_minutes(s.get("off_duration")) for s in ordered),
                "driver_code": first_driver_code,
                "driver_name": first_driver_name,
                "segment_count": len(ordered),
            }
        )
    return aggregated, plate_by_code


class BesttechClient:
    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        timeout: int | None = None,
        retries: int | None = None,
    ) -> None:
        self.base_url = (base_url or settings.BESTTECH_BASE_URL).rstrip("/")
        self.api_key = api_key or settings.BESTTECH_API_KEY
        self.timeout = timeout or settings.BESTTECH_TIMEOUT
        self.retries = retries or settings.BESTTECH_RETRIES
        self.session = requests.Session()

    # ------------------------------------------------------------------ http
    def _post(self, path: str, body: dict) -> dict:
        last_error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            try:
                response = self.session.post(
                    f"{self.base_url}/{path}",
                    json=body,
                    # ยืนยันจากการยิงจริง: ต้องปล่อยให้ requests ตั้ง Content-Type เป็น
                    # "application/json" เฉยๆ — ถ้าใส่ "; charset=utf-8" ต่อท้ายเองจะได้ HTTP 415
                    # (error_code: InvalidContentType) กลับมาแทน
                    headers={"Authorization": f"Bearer {self.api_key}"},
                    timeout=self.timeout,
                )
                response.raise_for_status()
                payload = response.json()
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                wait = 2**attempt
                log.warning(
                    "BESTTECH %s attempt %s/%s failed: %s — retrying in %ss",
                    path,
                    attempt,
                    self.retries,
                    exc,
                    wait,
                )
                if attempt < self.retries:
                    time.sleep(wait)
                continue

            if payload.get("what") == "error":
                error_code = payload.get("error_code")
                # ยืนยันจากการยิงจริง: ยิงถี่เกินไปจะได้ error.TooManyRequests กลับมาเป็น HTTP 200
                # (ไม่ใช่ HTTP 429 แบบ DTC) — retry ด้วย backoff เหมือน error เครือข่ายทั่วไป
                if error_code == "error.TooManyRequests" and attempt < self.retries:
                    wait = 2**attempt
                    log.warning("BESTTECH %s rate-limited — retrying in %ss", path, wait)
                    time.sleep(wait)
                    continue
                raise BesttechError(f"{path} returned {error_code}: {payload.get('msg')}")
            return payload
        raise BesttechError(f"{path} failed after {self.retries} attempts") from last_error

    # --------------------------------------------------------------- service
    def get_vehicle_daily_raw(self, start_day: date, end_day: date) -> list[dict]:
        """POST /concrete_vehicle_daily — ดิบๆ (1 แถวต่อ 1 engine cycle ต่อคัน)."""
        body = {"start_date": start_day.isoformat(), "end_date": end_day.isoformat()}
        payload = self._post("concrete_vehicle_daily", body)
        return payload.get("info") or []

    def get_vehicle_daily_report(self, day: date) -> tuple[list[dict], dict[str, str]]:
        """รายงานสรุปการวิ่งรถ 1 วัน — รวมทุก engine cycle เหลือ 1 record ต่อคัน.

        คืนคู่กับ ``plate_by_code`` เพื่อให้ ``get_do_report`` ของวันเดียวกันผูกทะเบียนได้
        """
        rows = self.get_vehicle_daily_raw(day, day)
        return _aggregate_vehicle_daily(rows)

    def get_do_report(
        self, day: date, start_time: str = "00:00:00", end_time: str = "23:59:59"
    ) -> list[dict]:
        """POST /concrete_do — ใบส่งคอนกรีตของวันนั้น คืนมาเป็น 1 แถวต่อ 1 ใบ (``do_no``) อยู่แล้ว"""
        body = {
            "start_date": day.isoformat(),
            "end_date": day.isoformat(),
            "start_time": start_time,
            "end_time": end_time,
        }
        payload = self._post("concrete_do", body)
        return payload.get("info") or []


# --------------------------------------------------------------------- mapping
# ลำดับฟิลด์ในทุก document จัดกลุ่มตามชนิดข้อมูล: text → number → date
# (ingest จะเขียนทับทั้ง document ทุกครั้ง ลำดับนี้จึงคงอยู่จริงใน MongoDB — เหมือน dtc.py/hino.py)


def _vehicle_daily_text_fields(record: dict, day: date, master: VehicleMasterLookup | None = None) -> dict:
    plate = normalize_plate(record.get("plate_raw") or record.get("vehicle_code"))
    vehicle = master.get(plate) if master else {f: None for f in MASTER_FIELDS}
    return {
        "vehicle_no": plate,
        "branch": vehicle["branch"],
        "brand": vehicle["brand"],
        "fleet": vehicle["fleet"],
        "plant": vehicle["plant"],
        # โค้ดรถภายในของ BESTTECH เช่น "ME001" — เก็บไว้ตรวจสอบย้อนหลัง/ผูกกับ concrete_do
        "besttech_vehicle_code": record.get("vehicle_code"),
        "date_key": date_key(day),
        "etl_months": month_key(day),
        "source": SOURCE,
        # ใช้ภายในตอน ingest เพื่อนับทะเบียนที่แปลงไม่สำเร็จ — ถูก pop ทิ้งก่อนเขียนลง DB
        "plate_normalized": is_normalized(plate),
    }


def map_vehicle_daily(
    record: dict, day: date, master: VehicleMasterLookup | None = None
) -> dict:
    """Aggregated per-vehicle-per-day row (จาก ``_aggregate_vehicle_daily``) -> ``drivinglog_besttech`` document."""
    document = _vehicle_daily_text_fields(record, day, master)
    # --- number ---
    document.update(
        {
            "distance_km": _round2(record.get("distance")),
            "start_mileage_km": _to_number(record.get("start_mileage")),
            "end_mileage_km": _to_number(record.get("end_mileage")),
            "volume": _to_number(record.get("volume")),
            "number_of_job": _to_number(record.get("number_of_job")),
            # หน่วยนาที — รวมจากทุก engine cycle ของวันนั้น (แปลงจาก "HH:MM" ที่ต้นทางส่งมา)
            "engine_on_minutes": _to_number(record.get("on_duration")),
            "engine_idle_minutes": _to_number(record.get("on_idle")),
            "engine_run_minutes": _to_number(record.get("on_run")),
            # ⚠️ ความหมายไม่ยืนยันจากผู้ให้บริการ (ดูคอมเมนต์บนสุดของไฟล์)
            "engine_off_minutes": _to_number(record.get("off_duration")),
            # จำนวนรอบ engine-on/off ที่ถูกรวมเข้าด้วยกันในวันนี้
            "segment_count": _to_number(record.get("segment_count")),
            "driver_code": record.get("driver_code") or None,
            "driver_name": record.get("driver_name") or None,
        }
    )
    # --- date ---
    document.update({"date": to_bson_datetime(day)})
    return document


def _concrete_do_text_fields(record: dict, day: date, master: VehicleMasterLookup | None = None) -> dict:
    # concrete_do ไม่มีทะเบียนติดมาด้วย มีแต่โค้ดรถ ("ME096") — ทะเบียนดิบมาจาก concrete_vehicle_daily
    # ของวันเดียวกัน ผูกไว้ล่วงหน้าใน "_plate_raw" ตอน ingest (ดู ingest_besttech_day)
    code = record.get("vehicle_no")
    plate = normalize_plate(record.get("_plate_raw") or code)
    vehicle = master.get(plate) if master else {f: None for f in MASTER_FIELDS}
    return {
        "do_no": record.get("do_no"),
        "vehicle_no": plate,
        "branch": vehicle["branch"],
        "brand": vehicle["brand"],
        "fleet": vehicle["fleet"],
        "plant": vehicle["plant"],
        "besttech_vehicle_code": code,
        "customer_code": record.get("customer_code") or None,
        "customer_name": record.get("customer_name") or None,
        "plant_code": record.get("plant_code") or None,
        "plant_name": record.get("plant_name") or None,
        "site_code": record.get("site_code") or None,
        "site_name": record.get("site_name") or None,
        "mix_code": record.get("mix_code") or None,
        "driver_code": record.get("driver_code") or None,
        "driver_name": record.get("driver_name") or None,
        # ค่าคุณสมบัติคอนกรีต (ยุบตัว/กำลังอัด) — มักว่างในข้อมูลจริง เก็บดิบๆ ไว้ตามที่ต้นทางส่งมา
        "slum": record.get("slum") or None,
        "strength": record.get("strength") or None,
        "date_key": date_key(day),
        "etl_months": month_key(day),
        "source": SOURCE,
        "plate_normalized": is_normalized(plate),
    }


def map_concrete_do(
    record: dict, day: date, master: VehicleMasterLookup | None = None
) -> dict:
    """Raw concrete_do row -> ``do_besttech`` document (1 เอกสารต่อ 1 ใบ/``do_no``)."""
    document = _concrete_do_text_fields(record, day, master)
    # --- number ---
    document.update(
        {
            "booking_volume": _to_number(record.get("booking_volume")),
            "actual_volume": _to_number(record.get("actual_volume")),
            "distance_km": _round2(record.get("distance")),
            "inbound_distance_km": _to_number(record.get("inbound_distance")),
            "outbound_distance_km": _to_number(record.get("outbound_distance")),
            "plant_to_plant_distance_km": _to_number(record.get("plant_to_plant_distance")),
            "plant_to_fdump_distance_km": _to_number(record.get("plant_to_fdump_distance")),
            "start_mileage_km": _to_number(record.get("start_mileage")),
            "end_mileage_km": _to_number(record.get("end_mileage")),
            # หน่วยนาที — เป็นตัวเลขล้วนจากต้นทางอยู่แล้ว (ไม่ใช่ "HH:MM" แบบ concrete_vehicle_daily)
            "dump_duration_minutes": _to_number(record.get("dump_duration")),
            "inbound_duration_minutes": _to_number(record.get("inbound_duration")),
            "outbound_duration_minutes": _to_number(record.get("outbound_duration")),
            "wait_duration_minutes": _to_number(record.get("wait_duration")),
        }
    )
    # --- date --- (เวลาที่ต้นทางส่งมาเป็น "YYYY-MM-DD HH:MM:SS" เวลาท้องถิ่น Asia/Bangkok)
    document.update(
        {
            "ticket_time": _to_datetime(record.get("ticket_time")),
            "plant_in_time": _to_datetime(record.get("plant_in_time")),
            "plant_out_time": _to_datetime(record.get("plant_out_time")),
            "site_in_time": _to_datetime(record.get("site_in_time")),
            "site_out_time": _to_datetime(record.get("site_out_time")),
            "dump_start_time": _to_datetime(record.get("dump_start_time")),
            "dump_end_time": _to_datetime(record.get("dump_end_time")),
            "plant_return_time": _to_datetime(record.get("plant_return_time")),
            "date": to_bson_datetime(day),
        }
    )
    return document
