"""SONGDEE (vehtec.ai) GPS API client and document mapping.

Endpoints used
    GetToken?username=&Password=
    GetVehicleViolation?jtoken=&requireddate=YYYY-MM-DD
    GetVehicleDistance?jtoken=&requireddate=YYYY-MM-DD

Raw payloads use terse column names (``os``, ``hb``, ``fatigue_cnt`` …).
The mapping tables below rename them to readable, grouped fields — each entry
is commented with what the counter actually measures. The original payload is
NOT stored: every raw column is covered by the tables, so keeping a duplicate
copy per document only wasted space.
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

SOURCE = "songdee"

# ---------------------------------------------------------------- field tables
# Format: raw API key -> field name stored in MongoDB   # what it counts
# All values are per vehicle, per day, and are counts unless noted otherwise.

# document["driving"] — พฤติกรรมการขับขี่ (จับจากตัวรถ/GPS)
_DRIVING = {
    "os": "overspeed",                      # จำนวนครั้งที่ขับเกินความเร็วกำหนด (รวมทุกถนน)
    "hwy": "overspeed_highway",             # เกินความเร็ว เฉพาะบนทางหลวง
    "nonhwy": "overspeed_non_highway",      # เกินความเร็ว เฉพาะนอกทางหลวง
    "hb": "harsh_brake",                    # เบรกกะทันหัน (harsh brake)
    "ha": "harsh_accel",                    # ออกตัว/เร่งกะทันหัน (harsh acceleration)
    "hc": "harsh_corner",                   # เข้าโค้งแรง/หักเลี้ยวกะทันหัน (harsh cornering)
    "sb": "seatbelt",                       # ไม่คาดเข็มขัดนิรภัย
    "idle": "idle",                         # จอดติดเครื่องนาน (engine idling)
    "unstp": "unauthorized_stop",           # จอดนอกจุดที่อนุญาต
    "unrd": "unauthorized_route",           # วิ่งออกนอกเส้นทางที่กำหนด
    "banhr": "banned_hour",                 # วิ่งในช่วงเวลาห้ามวิ่ง
    "cntdrv": "driver_change",              # จำนวนครั้งที่เปลี่ยนคนขับ
    "rs": "rs",                             # ⚠️ ผู้ให้บริการยังไม่ระบุความหมาย — คงชื่อเดิม
    "xc": "xc",                             # ⚠️ ผู้ให้บริการยังไม่ระบุความหมาย — คงชื่อเดิม
    "yc": "yc",                             # ⚠️ ผู้ให้บริการยังไม่ระบุความหมาย — คงชื่อเดิม
    "rsson_count": "rss_on",                # จำนวนครั้งที่ระบบ RSS (Roll Stability) ทำงาน
    "brake_pressure": "brake_pressure",     # จำนวนครั้งที่แรงดันลมเบรกผิดปกติ
}

# document["dms"] — Driver Monitoring System (กล้องจับพฤติกรรมคนขับ)
_DMS = {
    "fatigue_cnt": "fatigue",               # ตรวจพบอาการหลับใน/อ่อนล้า
    "distraction_cnt": "distraction",       # เหม่อ/ไม่มองถนน
    "eyesnotreg_cnt": "eyes_not_registered",# กล้องจับดวงตาไม่ได้ (บังหน้า/ใส่แว่นดำ)
    "yawning_cnt": "yawning",               # หาว
    "drinking_cnt": "drinking",             # ดื่มน้ำ/เครื่องดื่มขณะขับ
    "smoking_cnt": "smoking",               # สูบบุหรี่ขณะขับ
    "phonecall_cnt": "phone_call",          # ใช้โทรศัพท์ขณะขับ
    "nodriverdms_cnt": "no_driver",         # ไม่พบคนขับในที่นั่งขณะรถเคลื่อนที่
    "cameracover_cnt": "camera_cover",      # กล้อง DMS ถูกบัง/ปิด
}

# document["adas"] — Advanced Driver Assistance System (กล้องมองถนนหน้า)
_ADAS = {
    "headway_cnt": "headway",               # ขับจี้ท้าย ระยะห่างรถคันหน้าน้อยเกินไป
    "fc_cnt": "forward_collision",          # เตือนเสี่ยงชนท้าย (forward collision warning)
    "lldep_cnt": "lane_left_departure",     # ออกนอกเลนด้านซ้ายโดยไม่เปิดไฟเลี้ยว
    "rldep_cnt": "lane_right_departure",    # ออกนอกเลนด้านขวาโดยไม่เปิดไฟเลี้ยว
}

# document["totals"] — ยอดรวมที่ SONGDEE คำนวณมาให้
# ⚠️ ข้อมูลจริงที่ดึงมาส่งค่า 0 เสมอ (ฝั่งผู้ให้บริการยังไม่ได้เปิดใช้)
# ให้ใช้ drive_hours / work_hours และ violation_total ที่เราคำนวณเองแทน
_TOTALS = {
    "totdrv": "drive",                      # ยอดรวมเวลาขับ (ยังไม่ถูกใช้งานจากต้นทาง)
    "totwork": "work",                      # ยอดรวมเวลาทำงาน (ยังไม่ถูกใช้งานจากต้นทาง)
    "totvio": "violation",                  # ยอดรวมการฝ่าฝืน (ยังไม่ถูกใช้งานจากต้นทาง)
}


class SongdeeError(RuntimeError):
    """Raised when the SONGDEE API fails or answers with a non-zero code."""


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


class SongdeeClient:
    def __init__(
        self,
        base_url: str | None = None,
        username: str | None = None,
        password: str | None = None,
        timeout: int | None = None,
        retries: int | None = None,
    ) -> None:
        self.base_url = (base_url or settings.SONGDEE_BASE_URL).rstrip("/")
        self.username = username or settings.SONGDEE_USERNAME
        self.password = password or settings.SONGDEE_PASSWORD
        self.timeout = timeout or settings.SONGDEE_TIMEOUT
        self.retries = retries or settings.SONGDEE_RETRIES
        self.session = requests.Session()
        self._token: str | None = None

    # ------------------------------------------------------------------ http
    def _get(self, path: str, params: dict) -> dict:
        last_error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            try:
                response = self.session.get(
                    f"{self.base_url}/{path}", params=params, timeout=self.timeout
                )
                response.raise_for_status()
                return response.json()
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                wait = 2**attempt
                log.warning(
                    "SONGDEE %s attempt %s/%s failed: %s — retrying in %ss",
                    path,
                    attempt,
                    self.retries,
                    exc,
                    wait,
                )
                if attempt < self.retries:
                    time.sleep(wait)
        raise SongdeeError(f"{path} failed after {self.retries} attempts") from last_error

    def get_token(self, force: bool = False) -> str:
        if self._token and not force:
            return self._token
        payload = self._get(
            "GetToken", {"username": self.username, "Password": self.password}
        )
        # vResponseCode arrives as "0" (string) on this endpoint.
        if str(payload.get("vResponseCode")) != "0" or not payload.get("token"):
            raise SongdeeError(f"GetToken rejected: {payload}")
        self._token = payload["token"]
        return self._token

    def _fetch_rows(self, path: str, day: date) -> list[dict]:
        payload = self._get(
            path,
            {"jtoken": self.get_token(), "requireddate": day.isoformat()},
        )
        if str(payload.get("vResponseCode")) != "0":
            # A stale token is the usual cause — refresh once and retry.
            payload = self._get(
                path,
                {"jtoken": self.get_token(force=True), "requireddate": day.isoformat()},
            )
        if str(payload.get("vResponseCode")) != "0":
            raise SongdeeError(f"{path} returned {payload.get('vResponseCode')}")
        return payload.get("vData") or []

    def get_violations(self, day: date) -> list[dict]:
        return self._fetch_rows("GetVehicleViolation", day)

    def get_distances(self, day: date) -> list[dict]:
        return self._fetch_rows("GetVehicleDistance", day)


# --------------------------------------------------------------------- mapping
# ลำดับฟิลด์ในทุก document จัดกลุ่มตามชนิดข้อมูล: text → number → date
# (ingest จะเขียนทับทั้ง document ทุกครั้ง ลำดับนี้จึงคงอยู่จริงใน MongoDB)


def _text_fields(record: dict, day: date, master: VehicleMasterLookup | None = None) -> dict:
    """กลุ่มที่ 1 — text: ฟิลด์ระบุตัวตน ใช้ร่วมกันทั้งสอง collection."""
    plate = normalize_plate(record.get("vehicleno"))
    # ข้อมูลรถจาก master_data.vehicle_master (จับคู่ด้วยทะเบียน)
    # ถ้าไม่ส่ง master มา หรือหารถไม่เจอ จะได้ branch/brand/fleet/plant = None
    vehicle = (master.get(plate) if master else {f: None for f in MASTER_FIELDS})
    return {
        # ทะเบียนรถรูปแบบมาตรฐาน "สบ.xx-xxxx" — ใช้ join กับระบบอื่นของบริษัท
        "vehicle_no": plate,
        # --- 4 ฟิลด์ด้านล่างมาจาก master_data.vehicle_master (ดู services/vehicle_master.py) ---
        "branch": vehicle["branch"],  # สาขาที่รถสังกัด
        "brand": vehicle["brand"],    # ยี่ห้อรถ
        "fleet": vehicle["fleet"],    # กลุ่มงาน/ฟลีท
        "plant": vehicle["plant"],    # โรงงาน/หน่วยงานต้นสังกัด
        # วันที่ของข้อมูล รูปแบบ "2026-08-23" — ใช้เป็น key คู่กับ vehicle_no ตอน upsert
        "date_key": date_key(day),
        # เดือนของข้อมูล รูปแบบ "2026-08" — ไว้ query/รายงานรายเดือนแบบง่ายๆ
        # เช่น db.violation_songdee.find({ etl_months: "2026-08" })
        "etl_months": month_key(day),
        # ผู้ให้บริการ GPS ต้นทาง — เผื่อมีเจ้าอื่นมารวมใน collection เดียวกันภายหลัง
        "source": SOURCE,
        # ใช้ภายในตอน ingest เพื่อนับทะเบียนที่แปลงไม่สำเร็จ — ถูก pop ทิ้งก่อนเขียนลง DB
        "plate_normalized": is_normalized(plate),
    }


def _date_fields(day: date) -> dict:
    """กลุ่มที่ 3 — date. (``updated_at`` / ``ingested_at`` ถูกต่อท้ายตอน upsert)"""
    return {
        # วันที่ของข้อมูลในรูป datetime (เที่ยงคืน UTC) — ไว้ query แบบช่วงวันที่ใน Mongo
        "date": to_bson_datetime(day),
    }


def map_violation(
    record: dict, day: date, master: VehicleMasterLookup | None = None
) -> dict:
    """Raw violation row -> ``violation_songdee`` document."""
    # หมายเหตุ: ชื่อฟิลด์ต้นทางคือ drivehrs/workhrs แต่หน่วยจริงคือ "วินาที" ไม่ใช่ชั่วโมง
    # จึงหาร 3600 ก่อนเก็บ และเก็บเฉพาะหน่วยชั่วโมงอย่างเดียว
    drive_seconds = int(_to_number(record.get("drivehrs")))
    work_seconds = int(_to_number(record.get("workhrs")))

    driving = _group(record, _DRIVING)   # ดูคำอธิบายแต่ละตัวที่ตาราง _DRIVING
    dms = _group(record, _DMS)           # ดูคำอธิบายแต่ละตัวที่ตาราง _DMS
    adas = _group(record, _ADAS)         # ดูคำอธิบายแต่ละตัวที่ตาราง _ADAS

    document = _text_fields(record, day, master)
    # --- number ---
    document.update(
        {
            # ระยะทางที่วิ่งในวันนั้น หน่วยกิโลเมตร (จากฟิลด์ distance)
            "distance_km": _to_number(record.get("distance")),
            # เวลาขับรถจริง หน่วยชั่วโมง ทศนิยม 2 ตำแหน่ง — ใช้ทำรายงานได้เลย
            "drive_hours": round(drive_seconds / 3600, 2),
            # เวลาปฏิบัติงานรวม (รวมเวลาจอดรอ) หน่วยชั่วโมง ทศนิยม 2 ตำแหน่ง
            "work_hours": round(work_seconds / 3600, 2),
            # ยอดรวมการฝ่าฝืนทั้งหมดของรถคันนั้นในวันนั้น (driving + dms + adas)
            # คำนวณเองเพราะ totals.violation จากต้นทางยังเป็น 0 เสมอ
            "violation_total": sum(driving.values())
            + sum(dms.values())
            + sum(adas.values()),
            "driving": driving,
            "dms": dms,
            "adas": adas,
            "totals": _group(record, _TOTALS),  # ดูคำอธิบายแต่ละตัวที่ตาราง _TOTALS
        }
    )
    # --- date ---
    document.update(_date_fields(day))
    return document


def map_distance(
    record: dict, day: date, master: VehicleMasterLookup | None = None
) -> dict:
    """Raw distance row -> ``distance_songdee`` document."""
    document = _text_fields(record, day, master)
    # --- number ---
    document.update(
        {
            # ระยะทางรวมทั้งวัน หน่วยกิโลเมตร (จากฟิลด์ totaldistance)
            # หมายเหตุ: อาจไม่ตรงกับ distance_km ใน violation_songdee เพราะคนละ endpoint
            "total_distance_km": _to_number(record.get("totaldistance")),
        }
    )
    # --- date ---
    document.update(_date_fields(day))
    return document
