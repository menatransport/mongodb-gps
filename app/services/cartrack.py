"""CARTRACK Fleet API client และการ map เอกสารระยะทางรายวัน.

เอกสาร: https://developer.cartrack.com/docs/applications/fleet-api
OpenAPI: https://developer.cartrack.com/openapi/openapi.yaml (version 1.26.0824.1)

Base URL แยกรายประเทศ — ของไทยคือ ``https://fleetapi-th.cartrack.com/rest``
Auth: HTTP Basic ทุก request ต้องเป็น HTTPS — "API key" ที่ออกจาก Fleetweb
(Settings → API Settings) คือตัว *password* ของ basic auth เอง ไม่ใช่ header แยกต่างหาก
ในโปรเจกต์นี้จึงเก็บเป็น env ``CARTRACK_API_KEY`` (ชื่อตามหน้าเว็บ) แล้วส่งเป็น password

Endpoint ที่ใช้:
    GET /vehicles                             — รายชื่อรถทั้งหมด (paginated: data[] + meta)
    GET /vehicles/activity?filter[date]=       — เวลาขับ/เวลา idle/ignition ของทั้งฟลีทใน 1 วัน
                                                 (คำขอเดียวได้ทุกคัน — ใช้ enrich)
    GET /vehicles/{registration}/odometer      — ระยะทางจริงในช่วงเวลาที่ระบุ (หน่วยเมตร)

**ทำไมใช้ odometer ไม่ใช่ /trips**: spec ของ ``GET /trips`` เตือนไว้ตรงๆ ว่าการรวม
``trip_distance`` เพื่อหาระยะทางรายวันจะคลาดเคลื่อน เพราะทริปที่คร่อมเที่ยงคืนจะถูกนับเต็มทริป
ทั้งที่ควรนับแค่ส่วนที่อยู่ในวันนั้น และแนะนำให้ใช้ ``GET /vehicles/{registration}/odometer``
แทนสำหรับ "ระยะทางรายวันที่ถูกต้อง" — ซึ่งเป็นสิ่งที่ collection นี้ต้องการพอดี
ข้อแลกเปลี่ยนคือ odometer ยิงได้ทีละคัน (N คำขอต่อวัน) ต่างจาก terminus/dtc ที่ได้ทั้งฟลีท
ในคำขอเดียว จึงมี ``CARTRACK_THROTTLE_SECONDS`` ไว้หน่วงกัน rate limit

**ทำไม range backfill ไม่ยิงเป็นก้อนใหญ่**: odometer รับช่วงได้ถึง 31 วันจริง แต่คืนค่า
"ระยะทางรวมทั้งช่วง" ค่าเดียว ไม่ได้แยกรายวัน — backfill จึงต้องวนยิงทีละวันเท่านั้น
(ดู ``ingest_cartrack_range`` ใน app/services/ingest.py)

**ข้อแตกต่างจาก spec ที่ยืนยันจากการยิงจริง** (บัญชี Menatransport, 2026-09-01, 36 คัน):
    1. ``registration`` ไม่ใช่ทะเบียนไทย แต่เป็นรหัสภายในของ Cartrack (เช่น "0712633A")
       ทะเบียนจริงถอดออกมาได้ด้วย ``_plate_from_registration()`` และมีแค่ 7/36 คันที่กรอก
       ``client_vehicle_description`` ไว้ด้วย — ดู ``_pick_plate()``
       การเรียก odometer ยังต้องใช้ ``registration`` เป็น path param เหมือนเดิม
    2. odometer คืนคีย์ ``last_event_ts`` (spec เขียนว่า ``latest_event_ts``)
    3. activity คืนคีย์ ``total_break_time_trimmed`` (spec เขียนว่า ``total_break_hours_trimmed``)
   ข้อ 2-3 อ่านทั้งสองชื่อไว้ เผื่อ Cartrack แก้ให้ตรง spec ภายหลัง
"""

import logging
import re
import time
from datetime import date, datetime
from typing import Any

import requests
from requests.auth import HTTPBasicAuth

from app.config import settings
from app.services.vehicle_master import MASTER_FIELDS, VehicleMasterLookup
from app.utils.dates import date_key, month_key, to_bson_datetime
from app.utils.plate import is_normalized, normalize_plate

log = logging.getLogger(__name__)

SOURCE = "cartrack"

# รูปแบบ timestamp ที่ Cartrack ส่งกลับมา — spec ยกตัวอย่างทั้งแบบมี timezone offset
# ('2023-02-24 16:48:03+02') และแบบไม่มี ('2023-01-01 12:00:00')
_TS_FORMATS = ("%Y-%m-%d %H:%M:%S%z", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S")


class CartrackError(RuntimeError):
    """Raised when the CARTRACK Fleet API fails after retries."""


def _to_number(value: Any) -> float | int:
    if value is None or value == "":
        return 0
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0
    return int(number) if number.is_integer() else number


def _meters_to_km(value: Any) -> float | int:
    """เมตร -> กิโลเมตร ปัดทศนิยม 3 ตำแหน่ง (คงความละเอียดระดับเมตร)."""
    meters = _to_number(value)
    km = round(meters / 1000, 3)
    return int(km) if float(km).is_integer() else km


def _to_datetime(value: Any) -> datetime | None:
    """Timestamp string จาก API -> ``datetime`` (คง timezone ถ้ามีติดมา); ``None`` ถ้าแปลงไม่ได้."""
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).strip()
    # '+02' / '+07' เป็น offset แบบสองหลัก — %z ต้องการ '+0200' จึงเติม '00' ให้ก่อน
    if len(text) > 3 and (text[-3] in "+-") and text[-2:].isdigit():
        text = f"{text}00"
    for fmt in _TS_FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    log.debug("CARTRACK: แปลง timestamp ไม่ได้ %r", value)
    return None


class CartrackClient:
    def __init__(
        self,
        base_url: str | None = None,
        username: str | None = None,
        api_key: str | None = None,
        timeout: int | None = None,
        retries: int | None = None,
    ) -> None:
        self.base_url = (base_url or settings.CARTRACK_BASE_URL).rstrip("/")
        self.username = username or settings.CARTRACK_USERNAME
        self.api_key = api_key or settings.CARTRACK_API_KEY
        self.timeout = timeout or settings.CARTRACK_TIMEOUT
        self.retries = retries or settings.CARTRACK_RETRIES
        self.page_size = settings.CARTRACK_PAGE_SIZE
        self.throttle = settings.CARTRACK_THROTTLE_SECONDS
        self.session = requests.Session()
        # api_key ไปเป็น "password" ของ basic auth ตามที่ Cartrack กำหนด
        self.session.auth = HTTPBasicAuth(self.username, self.api_key)
        self.session.headers.update({"Accept": "application/json"})

    # ------------------------------------------------------------------ http
    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        last_error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            try:
                response = self.session.request(
                    method, f"{self.base_url}{path}", timeout=self.timeout, **kwargs
                )
                # 404 = ไม่มีข้อมูลของรถคันนี้ในช่วงที่ขอ (เช่น รถเพิ่งติดตั้งกล่อง) — ไม่ใช่ error
                # ที่ควร retry เหมือน terminus ที่ /drivingdistance/filter ตอบ 404 เมื่อวันว่าง
                if response.status_code == 404:
                    return None
                # 401/403 คือ credential ผิดหรือไม่มีสิทธิ์ — retry ไปก็ได้ผลเดิม ให้ fail ทันที
                if response.status_code in (401, 403):
                    raise CartrackError(
                        f"{path} ตอบ {response.status_code} — ตรวจ CARTRACK_USERNAME/CARTRACK_API_KEY "
                        f"และสิทธิ์ของ subuser"
                    )
                response.raise_for_status()
                return response.json()
            except CartrackError:
                raise
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                wait = 2**attempt
                log.warning(
                    "CARTRACK %s %s attempt %s/%s failed: %s — retrying in %ss",
                    method, path, attempt, self.retries, exc, wait,
                )
                if attempt < self.retries:
                    time.sleep(wait)
                continue
        raise CartrackError(f"{path} failed after {self.retries} attempts") from last_error

    @staticmethod
    def _data(payload: Any) -> Any:
        """ทุก endpoint ห่อผลลัพธ์ไว้ใน ``data`` (list สำหรับ collection, object สำหรับ resource เดี่ยว)."""
        if isinstance(payload, dict):
            return payload.get("data")
        return payload

    def _get_paginated(self, path: str, params: dict | None = None) -> list[dict]:
        """วน ``page`` จนกว่าจะครบตาม ``meta.last_page``.

        เผื่อกรณี API ไม่ส่ง ``meta`` กลับมา (เช่น empty-paginated-data ตาม spec) จะหยุดเมื่อ
        หน้าปัจจุบันได้ข้อมูลน้อยกว่า ``limit`` — กัน loop ไม่รู้จบ
        """
        rows: list[dict] = []
        page = 1
        while True:
            payload = self._request(
                "GET", path, params={**(params or {}), "page": page, "limit": self.page_size}
            )
            batch = self._data(payload) or []
            if not isinstance(batch, list):
                batch = [batch]
            rows.extend(batch)

            meta = payload.get("meta") if isinstance(payload, dict) else None
            last_page = (meta or {}).get("last_page")
            if last_page:
                if page >= int(last_page):
                    break
            elif len(batch) < self.page_size:
                break
            page += 1
        return rows

    # --------------------------------------------------------------- service
    def get_vehicles(self) -> list[dict]:
        """GET /vehicles — รายละเอียดรถทุกคันในบัญชี (paginated)."""
        return self._get_paginated("/vehicles")

    def get_registrations(self) -> list[str]:
        """เฉพาะทะเบียนดิบตามที่ Cartrack เก็บไว้ — ใช้เป็น path param ของ odometer."""
        return [
            str(v["registration"]).strip()
            for v in self.get_vehicles()
            if v.get("registration")
        ]

    def get_daily_activity(self, day: date) -> dict[str, dict]:
        """GET /vehicles/activity — เวลาขับ/idle/ignition ของทั้งฟลีทใน 1 วัน (คำขอเดียว).

        คืนเป็น dict ``registration -> row`` เพื่อให้ ``get_daily_distance`` ประกบกับผล
        odometer ของรถคันเดียวกันได้ตรงๆ
        """
        payload = self._request(
            "GET", "/vehicles/activity", params={"filter[date]": date_key(day)}
        )
        rows = self._data(payload) or []
        activity: dict[str, dict] = {}
        for row in rows:
            registration = str(row.get("registration") or "").strip()
            if registration:
                activity[registration] = row
        return activity

    def get_odometer(self, registration: str, start: str, end: str) -> dict | None:
        """GET /vehicles/{registration}/odometer — ระยะทาง (เมตร) ในช่วงที่ระบุ.

        ``start``/``end`` เป็นสตริงรูปแบบ ``YYYY-MM-DD HH:MM:SS`` ตาม spec (ช่วงไม่เกิน 31 วัน)
        คืน ``None`` เมื่อ API ตอบ 404 หรือไม่มี ``data`` (รถไม่มีข้อมูลในช่วงนั้น)
        """
        payload = self._request(
            "GET",
            f"/vehicles/{requests.utils.quote(str(registration), safe='')}/odometer",
            params={"start_timestamp": start, "end_timestamp": end},
        )
        data = self._data(payload)
        return data if isinstance(data, dict) else None

    def get_daily_distance(
        self, day: date, vehicles: list[dict] | None = None
    ) -> list[dict]:
        """ระยะทาง + กิจกรรมของรถทุกคันใน 1 วัน — 1 แถวต่อ 1 คัน.

        รวมผลจาก 2 endpoint เข้าด้วยกันที่ชั้น client (เหมือน ``DtcClient.get_daily_report``
        ที่กรอง/ประกบข้อมูลให้เสร็จก่อนส่งออก) เพื่อให้ ``ingest_cartrack_day`` เห็นแถวที่
        พร้อม map ลง MongoDB ทันที

        รับ vehicle record เต็มจาก ``/vehicles`` (ไม่ใช่แค่ทะเบียน) เพราะทะเบียนไทยที่ต้องใช้
        เป็น ``vehicle_no`` อยู่ใน ``client_vehicle_description`` ไม่ใช่ ``registration``
        ที่ใช้ยิง API — ดู ``_pick_plate()``

        รถที่ไม่มีข้อมูล odometer เลยในวันนั้นยังคงคืนเป็นแถว (ระยะทาง 0) — เพื่อให้รายงาน
        รายเดือนแยกได้ว่า "รถจอดทั้งวัน" ต่างจาก "ไม่มีรถคันนี้ในระบบ"
        """
        fleet = vehicles if vehicles is not None else self.get_vehicles()
        if not fleet:
            return []

        start = f"{date_key(day)} 00:00:00"
        end = f"{date_key(day)} 23:59:59"
        activity = self.get_daily_activity(day)

        rows: list[dict] = []
        for index, vehicle in enumerate(fleet):
            registration = str(vehicle.get("registration") or "").strip()
            if not registration:
                continue
            odometer = self.get_odometer(registration, start, end) or {}
            rows.append(
                {
                    "vehicle": vehicle,
                    "registration": registration,
                    "odometer": odometer,
                    "activity": activity.get(registration, {}),
                }
            )
            if self.throttle and index < len(fleet) - 1:
                time.sleep(self.throttle)
        return rows


# registration ของ Cartrack = "0" + ทะเบียน 6 หลัก + ตัวอักษรต่อท้าย (ถ้ามี)
#   "0712633A" -> 712633 -> สบ.71-2633     "0716737" -> 716737 -> สบ.71-6737
# ตัวอักษรท้ายเป็นรหัสรุ่น/การเปลี่ยนกล่องของ Cartrack ไม่ใช่ส่วนหนึ่งของทะเบียน
_REGISTRATION_RE = re.compile(r"^0*(\d{6})[A-Za-z]*$")


def _plate_from_registration(registration: Any) -> str | None:
    """ถอดทะเบียนไทยออกจากรหัส ``registration`` ของ Cartrack; ``None`` ถ้ารูปแบบไม่เข้าเกณฑ์.

    พิสูจน์กับข้อมูลจริงทั้ง 36 คันแล้ว (2026-09-01): 7 คันที่กรอก ``client_vehicle_description``
    ไว้ให้ผลตรงกับสูตรนี้ทุกคัน (mismatch 0) และอีก 29 คันที่ไม่ได้กรอก สูตรนี้ให้ทะเบียนที่
    หาเจอใน ``master_data.vehicle_master`` ครบทุกคัน
    """
    match = _REGISTRATION_RE.match(str(registration or "").strip())
    if not match:
        return None
    digits = match.group(1)
    return f"{settings.PLATE_PREFIX}{digits[:2]}-{digits[2:]}"


def _pick_plate(vehicle: dict, registration: Any) -> tuple[str | None, str | None]:
    """เลือกทะเบียนไทยจาก vehicle record — คืน ``(ทะเบียนที่ normalize แล้ว, ค่าดิบที่ใช้)``.

    ลำดับการเลือก:
        1. ``client_vehicle_description`` ทั้งสามช่อง — เป็นค่าที่คนกรอกเองในหน้า Fleetweb
           จึงให้ชนะก่อน (มีแค่ 7/36 คันที่กรอกไว้ และทุกคันตรงกับสูตรข้อ 2)
        2. ถอดจาก ``registration`` ด้วย ``_plate_from_registration()`` — ครอบคลุมอีก 29 คัน
        3. ถ้าไม่เข้าเกณฑ์ทั้งคู่ ใช้ ``registration`` ดิบ เพื่อไม่ให้รถหายไปจากรายงาน
           (``plate_normalized`` จะเป็น False และถูกรายงานใน ``unrecognized_plates``)
    """
    for field in (
        "client_vehicle_description",
        "client_vehicle_description2",
        "client_vehicle_description3",
    ):
        candidate = normalize_plate((vehicle or {}).get(field))
        if is_normalized(candidate):
            return candidate, (vehicle or {}).get(field)

    derived = _plate_from_registration(registration)
    if derived:
        return derived, registration

    return normalize_plate(registration), registration


# --------------------------------------------------------------------- mapping
# ลำดับฟิลด์ในทุก document จัดกลุ่มตามชนิดข้อมูล: text → number → date
# (ingest เขียนทับทั้ง document ทุกครั้ง ลำดับนี้จึงคงอยู่จริงใน MongoDB — เหมือน terminus.py)


def map_distance(record: dict, day: date, master: VehicleMasterLookup | None = None) -> dict:
    """แถวจาก ``CartrackClient.get_daily_distance`` -> ``distance_cartrack`` document."""
    raw_registration = record.get("registration")
    odometer = record.get("odometer") or {}
    activity = record.get("activity") or {}
    source_vehicle = record.get("vehicle") or {}

    plate, plate_source = _pick_plate(source_vehicle, raw_registration)
    vehicle = master.get(plate) if master else {f: None for f in MASTER_FIELDS}

    document = {
        "vehicle_no": plate,
        "branch": vehicle["branch"],
        "brand": vehicle["brand"],
        "fleet": vehicle["fleet"],
        "plant": vehicle["plant"],
        # รหัสที่ Cartrack ใช้เป็น path param ของทุก endpoint ("0712633A") — ไม่ใช่ทะเบียนไทย
        # เก็บไว้เพื่อย้อนกลับไปเรียก API ด้วยค่านี้ได้ตรงๆ
        "registration": raw_registration,
        # ค่าดิบที่ถูกเลือกมาแปลงเป็น vehicle_no ("71-2633") — ไว้ตรวจว่าหยิบมาจากช่องไหน
        "plate_source": plate_source,
        "vehicle_name": source_vehicle.get("vehicle_name"),
        "vehicle_id": odometer.get("vehicle_id") or activity.get("vehicle_id"),
        "chassis_number": (
            odometer.get("chassis_number")
            or activity.get("chassis_number")
            or source_vehicle.get("chassis_number")
        ),
        "terminal_serial": odometer.get("terminal_serial") or source_vehicle.get("terminal_serial"),
        # hh:mi จาก /vehicles/activity — total_working_hours นับทริปที่คร่อมเที่ยงคืนไว้กับ
        # วันที่ทริปเริ่ม ส่วน trimmed คือเวลาดับเครื่องระหว่างสตาร์ทครั้งแรกถึงดับครั้งสุดท้าย
        "total_working_hours": activity.get("total_working_hours"),
        "total_break_hours": activity.get("total_break_hours"),
        # response จริงใช้ชื่อ total_break_time_trimmed — spec เขียน total_break_hours_trimmed
        "total_break_hours_trimmed": (
            activity.get("total_break_time_trimmed")
            or activity.get("total_break_hours_trimmed")
        ),
        "date_key": date_key(day),
        "etl_months": month_key(day),
        "source": SOURCE,
        # ใช้ภายในตอน ingest เพื่อนับทะเบียนที่แปลงไม่สำเร็จ — ถูก pop ทิ้งก่อนเขียนลง DB
        "plate_normalized": is_normalized(plate),
    }
    # --- number ---
    document.update(
        {
            "distance_km": _meters_to_km(odometer.get("distance")),
            "start_odometer_km": _meters_to_km(odometer.get("start_odometer_value")),
            "end_odometer_km": _meters_to_km(odometer.get("end_odometer_value")),
            "current_odometer_km": _meters_to_km(odometer.get("current_odometer_value")),
            "driving_time_seconds": _to_number(activity.get("driving_time_seconds")),
            "idle_time_seconds": _to_number(activity.get("idle_time_seconds")),
            # true = odometer ถูกรีเซ็ตในช่วงวันนั้น (เปลี่ยน config GPS→CAN หรือรีเซ็ตเอง)
            # ทำให้ distance_km ของวันนั้นเชื่อไม่ได้เต็มที่ — เก็บธงไว้ให้ตรวจสอบย้อนหลัง
            "odometer_reset": bool(odometer.get("odometer_reset")),
            # true = เปลี่ยนกล่อง Cartrack ระหว่างช่วง (ซ่อม/เปลี่ยนเครื่อง) ค่าที่อ่านอาจกระโดด
            "terminal_has_changed": bool(odometer.get("terminal_has_changed")),
            # false = ไม่มี data ตอบกลับจาก odometer เลย (404 หรือ data: null)
            "has_odometer_data": bool(odometer),
        }
    )
    # --- date ---
    document.update(
        {
            "date": to_bson_datetime(day),
            "first_ignition_on": _to_datetime(activity.get("first_ignition_on")),
            "last_ignition_off": _to_datetime(activity.get("last_ignition_off")),
            # เวลาล่าสุดที่กล่องส่งข้อมูลเข้าระบบ — ถ้าเก่ากว่าวันที่ขอ แปลว่ารถอยู่นอกสัญญาณ
            # และตัวเลขของวันนั้นอาจยังไม่ครบ (spec แนะนำให้กลับมาดึงซ้ำภายหลัง)
            # response จริงใช้ชื่อ last_event_ts — spec เขียน latest_event_ts
            "latest_event_ts": _to_datetime(
                odometer.get("last_event_ts") or odometer.get("latest_event_ts")
            ),
        }
    )
    return document
