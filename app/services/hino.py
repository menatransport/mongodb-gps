"""HINO CONNECT (onelink-iot.com) API client and document mapping.

Endpoints used
    POST {HINO_LOGIN_BASE_URL}/users/auth/login        — ขอ accessToken/redisKey
    POST {HINO_LOGIN_BASE_URL}/fleet/ListMember         — รายชื่อรถทั้งหมดในบัญชี (ไว้ทำ vid_list)
    POST {HINO_REPORT_BASE_URL}/fleet/report/driving    — รายงานสรุปการขับขี่รายวัน (คนละโดเมน มี "2" ต่อท้าย)

Login แล้วใช้ ``accessToken`` (ส่งดิบๆ ที่ header ``Authorization``, ไม่มีคำว่า "Bearer" นำหน้า
— ยืนยันจากการดักทราฟฟิกจริงของหน้าเว็บ) และ ``redisKey`` (ที่ header ``x-api-key``) ในทุก call
ถัดไป เหมือนรูปแบบ get_token ของ SONGDEE — ตรวจ credential ผิดได้ตั้งแต่ login ไม่ต้องรอ call จริง

รายงาน ``fleet/report/driving`` ส่ง ``vid_list`` ทั้งหมดได้ในครั้งเดียว (ยืนยันแล้วว่ารับ 47 คันพร้อม
กันได้จริง) — ไม่เลียนแบบพฤติกรรมหน้าเว็บที่ยิงทีละคัน ฟังก์ชันนี้แบ่ง chunk แบบป้องกันไว้เผื่อ fleet
โตมาก (ค่าเริ่มต้น 200 คัน/ครั้ง) แต่ ณ ขนาด fleet ปัจจุบัน (~47 คัน) จะยิงแค่ 1 ครั้งเสมอ

หน่วยของหลายฟิลด์ไม่มีเอกสารยืนยันจากผู้ให้บริการ — ดูคำอธิบายที่ตาราง ``_EVENTS`` และใน
``map_driving_log`` ว่าฟิลด์ไหน "สันนิษฐาน" (มีเหตุผลรองรับ) กับฟิลด์ไหน "ไม่ยืนยันหน่วย" (ไม่กล้าเดา)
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

SOURCE = "hino"

# ส่งทีละไม่เกินเท่านี้ต่อ HTTP call — ป้องกันไว้เผื่อ fleet โตมาก
# (ยืนยันด้วย curl จริงว่า vid_list รับทั้ง 47 คันในครั้งเดียวได้สบายๆ)
_MAX_VID_CHUNK = 200

# document["events"] — ตัวนับพฤติกรรม/เหตุการณ์รายวัน (ฝั่ง Hino เรียกกลุ่มนี้ว่า dlt_*/count ต่างๆ)
# ทุกค่าเป็น "จำนวนครั้ง ต่อรถ 1 คัน ต่อ 1 วัน" เหมือนกับ driving/dms/adas ของ SONGDEE
_EVENTS = {
    "dlt_overspd": "overspeed_alerts",          # แจ้งเตือนขับเกินความเร็ว (คนละตัวกับ overspd_total)
    "dlt_driving4h": "continuous_driving_4h",   # ขับต่อเนื่องเกิน 4 ชั่วโมงโดยไม่พัก
    "dlt_driving8h": "continuous_driving_8h",   # ขับต่อเนื่องเกิน 8 ชั่วโมงโดยไม่พัก
    "dlt_notswipe": "card_not_swiped",          # ไม่รูดบัตรคนขับ
    "dlt_unmached": "driver_mismatch",          # บัตรคนขับไม่ตรงกับที่ลงทะเบียน
    "dlt_unplug": "card_unplugged",             # ถอดบัตรคนขับระหว่างขับ
    "pto_count": "pto_activation",              # เปิดใช้งาน PTO (power take-off)
    "power_mode_count": "power_mode",           # ⚠️ ผู้ให้บริการยังไม่ระบุความหมายชัดเจน — คงชื่อไว้ตามที่ตั้ง
    "parking_brake_count": "parking_brake",     # ใช้เบรกมือ/parking brake
    "idle_up_switch_count": "idle_up_switch",   # ⚠️ ผู้ให้บริการยังไม่ระบุความหมายชัดเจน — คงชื่อไว้ตามที่ตั้ง
    # Hino มี "ระดับ" overspeed ของตัวเอง 4 ระดับ (threshold ของแต่ละระดับไม่มีเอกสารยืนยัน)
    "overspd_hino_1": "overspeed_tier_1",
    "overspd_hino_2": "overspeed_tier_2",
    "overspd_hino_3": "overspeed_tier_3",
    "overspd_hino_4": "overspeed_tier_4",
}


class HinoError(RuntimeError):
    """Raised when the HINO CONNECT API fails or answers with a non-200 code."""


def _to_number(value: Any) -> float | int:
    if value is None or value == "":
        return 0
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0
    return int(number) if number.is_integer() else number


def _group(record: dict, mapping: dict[str, str]) -> dict[str, float | int]:
    return {name: _to_number(record.get(key)) for key, name in mapping.items()}


def _chunks(items: list, size: int) -> list[list]:
    return [items[i : i + size] for i in range(0, len(items), size)] or [[]]


class HinoClient:
    def __init__(
        self,
        login_base_url: str | None = None,
        report_base_url: str | None = None,
        username: str | None = None,
        password: str | None = None,
        timeout: int | None = None,
        retries: int | None = None,
    ) -> None:
        self.login_base_url = (login_base_url or settings.HINO_LOGIN_BASE_URL).rstrip("/")
        self.report_base_url = (report_base_url or settings.HINO_REPORT_BASE_URL).rstrip("/")
        self.username = username or settings.HINO_USERNAME
        self.password = password or settings.HINO_PASSWORD
        self.timeout = timeout or settings.HINO_TIMEOUT
        self.retries = retries or settings.HINO_RETRIES
        self.session = requests.Session()

        self._access_token: str | None = None
        self._api_key: str | None = None  # redisKey
        self._user_id: int | None = None

    # ------------------------------------------------------------------ http
    def _post(self, base_url: str, path: str, body: dict, headers: dict | None = None) -> dict:
        last_error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            try:
                response = self.session.post(
                    f"{base_url}/{path}",
                    json=body,
                    headers=headers,
                    timeout=self.timeout,
                )
                response.raise_for_status()
                return response.json()
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                wait = 2**attempt
                log.warning(
                    "HINO %s attempt %s/%s failed: %s — retrying in %ss",
                    path,
                    attempt,
                    self.retries,
                    exc,
                    wait,
                )
                if attempt < self.retries:
                    time.sleep(wait)
        raise HinoError(f"{path} failed after {self.retries} attempts") from last_error

    def _auth_headers(self) -> dict:
        # ยืนยันจากทราฟฟิกจริงของหน้าเว็บ: Authorization ส่ง JWT ดิบๆ ไม่มีคำว่า "Bearer" นำหน้า
        return {
            "Authorization": self._access_token or "",
            "x-api-key": self._api_key or "",
        }

    def login(self, force: bool = False) -> int:
        """ขอ accessToken/redisKey/user_id — เรียกแบบ fail-fast เพื่อเช็ค credential ก่อน call จริง."""
        if self._access_token and self._api_key and self._user_id and not force:
            return self._user_id

        payload = self._post(
            self.login_base_url,
            "users/auth/login",
            {"username": self.username, "password": self.password, "applicationId": 1},
        )
        token_info = payload.get("userTokenInfo") or {}
        access_token = token_info.get("accessToken")
        user_id = payload.get("userId")
        if not user_id or not access_token:
            raise HinoError(f"login rejected: {payload}")

        self._user_id = user_id
        self._access_token = access_token
        self._api_key = payload.get("redisKey")
        return self._user_id

    def list_vehicles(self) -> list[dict]:
        """POST /fleet/ListMember — รายชื่อรถทั้งหมดในบัญชี ใช้เป็นแหล่ง vid_list เท่านั้น

        รถบางคันยังไม่ลงทะเบียนทะเบียนใน Hino จะได้ vehicle_name/license_plate_no = None —
        เก็บไว้ (ไม่ตัดทิ้ง) เพราะ report endpoint จะยังคืนข้อมูลของ vid นั้นมาด้วย
        """
        self.login()
        payload = self._post(
            self.login_base_url, "fleet/ListMember", {"user_id": self._user_id}, self._auth_headers()
        )
        if payload.get("code") != 200:
            # token อาจหมดอายุ — login ใหม่แล้วลองอีกครั้ง (เหมือน SONGDEE retry-once-on-stale-token)
            self.login(force=True)
            payload = self._post(
                self.login_base_url,
                "fleet/ListMember",
                {"user_id": self._user_id},
                self._auth_headers(),
            )
        if payload.get("code") != 200:
            raise HinoError(f"ListMember returned {payload.get('code')}: {payload.get('message')}")
        return payload.get("result") or []

    def get_driving_report(self, day: date, vid_list: list[int]) -> list[dict]:
        """POST /fleet/report/driving — รายงานสรุปการขับขี่ 1 วัน ของทุก vid ใน ``vid_list``

        ``fleet_id`` ส่งเป็น string "1" คงที่เสมอ (ยืนยันจากทราฟฟิกจริงของหน้าเว็บ แม้รถแต่ละคันจะ
        สังกัด internal fleet_id ต่างกันก็ตาม — ไม่ต้องวนยิงทีละ fleet_id)
        """
        self.login()
        dtstart = f"{day.isoformat()} 00:00:00"
        dtstop = f"{day.isoformat()} 23:59:59"

        results: list[dict] = []
        for chunk in _chunks(vid_list, _MAX_VID_CHUNK):
            if not chunk:
                continue
            body = {
                "vid_list": chunk,
                "dtstart": dtstart,
                "dtstop": dtstop,
                "fleet_id": "1",
                "user_id": self._user_id,
            }
            payload = self._post(
                self.report_base_url, "fleet/report/driving", body, self._auth_headers()
            )
            if payload.get("code") != 200:
                self.login(force=True)
                payload = self._post(
                    self.report_base_url, "fleet/report/driving", body, self._auth_headers()
                )
            if payload.get("code") != 200:
                raise HinoError(
                    f"report/driving returned {payload.get('code')}: {payload.get('message')}"
                )
            results.extend(payload.get("result") or [])
        return results


# --------------------------------------------------------------------- mapping
# ลำดับฟิลด์ในทุก document จัดกลุ่มตามชนิดข้อมูล: text → number → date
# (ingest จะเขียนทับทั้ง document ทุกครั้ง ลำดับนี้จึงคงอยู่จริงใน MongoDB — เหมือน songdee.py)


def _text_fields(record: dict, day: date, master: VehicleMasterLookup | None = None) -> dict:
    """กลุ่มที่ 1 — text: ฟิลด์ระบุตัวตน"""
    raw_plate = record.get("license_plate_no") or record.get("licenseplate")
    plate = normalize_plate(raw_plate)
    # ข้อมูลรถจาก master_data.vehicle_master (จับคู่ด้วยทะเบียน)
    vehicle = master.get(plate) if master else {f: None for f in MASTER_FIELDS}
    return {
        # ทะเบียนรถรูปแบบมาตรฐาน "สบ.xx-xxxx" — รถที่ยังไม่ลงทะเบียนทะเบียนใน Hino จะได้ None
        "vehicle_no": plate,
        # --- 4 ฟิลด์ด้านล่างมาจาก master_data.vehicle_master (ดู services/vehicle_master.py) ---
        "branch": vehicle["branch"],
        "brand": vehicle["brand"],
        "fleet": vehicle["fleet"],
        "plant": vehicle["plant"],
        # ชื่อ fleet ของ Hino เอง (ต้นทาง key ชื่อ "fleet_name") — ตั้งชื่อใหม่กันชนกับ "fleet" ของ master
        "hino_fleet_name": record.get("fleet_name"),
        "date_key": date_key(day),
        "etl_months": month_key(day),
        "source": SOURCE,
        # ใช้ภายในตอน ingest เพื่อนับทะเบียนที่แปลงไม่สำเร็จ — ถูก pop ทิ้งก่อนเขียนลง DB
        "plate_normalized": is_normalized(plate),
    }


def _date_fields(day: date) -> dict:
    """กลุ่มที่ 3 — date. (``updated_at`` / ``ingested_at`` ถูกต่อท้ายตอน upsert)"""
    return {
        "date": to_bson_datetime(day),
    }


def map_driving_log(
    record: dict, day: date, master: VehicleMasterLookup | None = None
) -> dict:
    """Raw driving-summary row -> ``drivinglog_hino`` document."""
    events = _group(record, _EVENTS)

    document = _text_fields(record, day, master)
    # --- number ---
    document.update(
        {
            "distance_km": _to_number(record.get("total_distance")),
            # total_time=27606 (~7.7 ชม.) ต่อ 1 วัน สมเหตุสมผลกับหน่วย "วินาที" — สันนิษฐานหน่วยวินาที
            # (ผู้ให้บริการไม่ยืนยันหน่วยในเอกสาร)
            "duration_seconds": _to_number(record.get("total_time")),
            "speed_max_kmh": _to_number(record.get("speed_max")),
            "speed_min_kmh": _to_number(record.get("speed_min")),
            "speed_avg_kmh": _to_number(record.get("speed_avg")),
            "fuel_used_liters": _to_number(record.get("fuel_used")),
            "fuel_consumption_km_per_liter": _to_number(record.get("fuel_cons")),
            "carbon_footprint_kg": _to_number(record.get("carbon_footprint")),
            "overspeed_count": _to_number(record.get("overspd_total")),
            # ⚠️ หน่วยไม่ยืนยันจากผู้ให้บริการ (วินาที/นาที ไม่ชัดเจนจากขนาดตัวเลขตัวอย่าง)
            "overspeed_time": _to_number(record.get("overspd_time")),
            "overspeed_distance_km": _to_number(record.get("overspd_distance")),
            "park_engine_on_count": _to_number(record.get("park_with_engine_on_count")),
            # ⚠️ หน่วยไม่ยืนยันจากผู้ให้บริการ
            "park_engine_on_time": _to_number(record.get("park_with_engine_on_time")),
            # "count" จากต้นทางไม่มีคำอธิบาย —ตั้งชื่อ trip_count เป็นการเดาที่ดีที่สุด (เที่ยววิ่ง/รอบ)
            "trip_count": _to_number(record.get("count")),
            "events": events,  # ดูคำอธิบายแต่ละตัวที่ตาราง _EVENTS
        }
    )
    # --- date ---
    document.update(_date_fields(day))
    return document
