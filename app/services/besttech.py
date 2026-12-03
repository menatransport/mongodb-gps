"""BESTTECH (bestgeosystem.com) — GPS ของรถโม่ปูน/คอนกรีต — API client และ document mapping.

Endpoints used
    POST {BESTTECH_BASE_URL}/concrete_vehicle_daily   — สรุปรอบวิ่งรถ (engine-cycle) รายวัน
    POST {BESTTECH_BASE_URL}/concrete_do              — ใบส่งคอนกรีตแต่ละใบ (delivery order)

Auth (ไม่มีเอกสารยืนยันจากผู้ให้บริการ — ยืนยันจากการยิงจริงเท่านั้น):
    header ``Authorization: Bearer <BESTTECH_API>`` — ลอง header ``apikey`` ตรงๆ ก่อนแล้วได้
    ``error.TokenNotFound`` กลับมา ("User token not found. Please re-login again.") จึงสรุปว่า
    ต้องเป็นรูปแบบ Bearer token เท่านั้น ทุก response หุ้มด้วย envelope ``{info, what}`` เมื่อสำเร็จ
    หรือ ``{error_code, msg, what: "error"}`` เมื่อล้มเหลว

``concrete_vehicle_daily`` ส่ง "หลายแถวต่อคันต่อวัน" กลับมาได้ — และแถวเหล่านั้นเป็น **สรุปของ
วันเดียวกันที่ซ้ำ/คาบเกี่ยวกัน ไม่ใช่รอบสตาร์ทเครื่อง (engine cycle) ที่แยกจากกัน** (ยืนยันจาก
ข้อมูลจริงวันที่ 2026-09-13: ME002 ส่งมา 2 แถว distance 22.3 เท่ากัน start/end_mileage เท่ากัน
ทั้งคู่; ME018 ส่งมา 3 แถว โดย 2 แถวเป็น 6825.6 -> 6967.8 distance 142.1 เหมือนกันเป๊ะ)
ดังนั้น **ห้ามบวกระยะทางรวมกันเด็ดขาด** — ของเดิมที่บวกรวมทำให้ระยะทางเบิ้ลเป็นเกือบ 2 เท่า
``pick_vehicle_daily`` ด้านล่างจึงเลือก "แถวที่ระยะทางมากที่สุด" ของทะเบียนนั้นในวันนั้นมาเป็น
ตัวแทนเพียงแถวเดียว (tie-break: on_duration ยาวกว่า แล้วค่อย end_time ล่าสุด) และใช้ค่าจากแถว
ที่เลือกมาทั้งแถว เพื่อให้ ระยะทาง/mileage/เวลา เป็นชุดเดียวกันที่สอดคล้องกัน

การจัดกลุ่มใช้ "ทะเบียนที่ normalize แล้ว" เป็นคีย์ (ไม่ใช่โค้ดรถ) — ถ้าทะเบียนเดียวกันผูกกับโค้ดรถ
มากกว่าหนึ่งโค้ดในวันเดียวกัน (เช่นเปลี่ยนกล่อง GPS) ก็ยังเหลือ 1 record ต่อคันต่อวันตามคีย์ unique
``(date_key, vehicle_no)`` ของ collection

ฟิลด์ ``vehicle_no`` ของทั้งสอง endpoint คนละรูปแบบกัน:
    - concrete_vehicle_daily: "ME001 (71-1569 สบ.)"  — มีทะเบียนติดมาด้วยในวงเล็บ
      (บางคันไม่มีวงเล็บ ส่งมาเป็น "71-9290 สระบุรี" ตรงๆ — normalize_plate รองรับทั้งสองแบบ)
    - concrete_do:            "ME096"                — โค้ดภายในเปล่าๆ ไม่มีทะเบียน
ดังนั้น ``ingest_besttech_day`` (app/services/ingest.py) จะดึง concrete_vehicle_daily ก่อนเสมอ
เพื่อสร้างแผนที่ "โค้ด -> ทะเบียนดิบ" แล้วส่งต่อให้ตอน map ข้อมูล concrete_do ผูกทะเบียนให้

ฟิลด์เวลาแบบ "HH:MM" (on_duration/on_idle/on_run/off_duration ของ concrete_vehicle_daily) แปลง
เป็นนาทีด้วย ``_duration_minutes`` — ค่าที่เก็บคือค่าของแถวที่ถูกเลือกแถวเดียว ไม่ใช่ผลรวม
ส่วน ``off_duration`` ความหมายที่แน่ชัดไม่มีเอกสารยืนยัน เก็บไว้ตามที่ต้นทางส่งมาเฉยๆ
"""

import logging
import re
import time
from datetime import date, datetime, timedelta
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

# ระยะทางต่อคันต่อวันที่เกินค่านี้ถือว่าเป็นแถวเสียจากต้นทาง ไม่ใช่ระยะทางจริง — เกิดตอนที่กล่อง GPS
# ส่ง start_mileage = 0 มา ทำให้ distance = เลขไมล์สะสมทั้งคัน (ยืนยันจากข้อมูลจริง 2026-06-22:
# ME134 ส่ง 2 แถว แถวหนึ่ง start_mileage 0 -> end_mileage 582082.1 distance 582082.1 ขณะที่อีกแถว
# start_mileage 582082 -> end_mileage 582082.1 distance 0.1 ซึ่งคือค่าจริง) รถโม่ปูนวิ่งจริงสูงสุด
# ราว 400 กม./วัน จึงตั้งเพดานไว้กว้างๆ ที่ 1000
MAX_PLAUSIBLE_DAILY_KM = 1000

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


def _pick_key(row: dict) -> tuple:
    """คีย์เลือก "แถวตัวแทน" ของวัน: ระยะทางมากสุด -> on_duration ยาวสุด -> end_time ล่าสุด."""
    return (
        _to_number(row.get("distance")),
        _duration_minutes(row.get("on_duration")),
        str(row.get("end_time") or ""),
    )


def _first_non_empty(rows: list[dict], field: str) -> Any:
    return next((r.get(field) for r in rows if r.get(field)), None)


def pick_vehicle_daily(rows: list[dict]) -> tuple[list[dict], dict[str, str]]:
    """1 record ต่อ 1 ทะเบียนต่อวัน โดย **เลือกแถวที่ระยะทางมากที่สุด** (ไม่บวกรวมกัน).

    ต้นทางส่งสรุปของวันเดียวกันซ้ำ/คาบเกี่ยวกันได้หลายแถว (ดูคอมเมนต์บนสุดของไฟล์) การบวกรวม
    จะทำให้ระยะทางเบิ้ล จึงเลือกมาแถวเดียวแล้วใช้ค่าทั้งแถวนั้น — โดยตัดแถวที่ระยะทางเกิน
    ``MAX_PLAUSIBLE_DAILY_KM`` (แถวเสียที่ distance = เลขไมล์สะสม) ออกก่อนเลือก

    คืนค่าคู่กับ ``plate_by_code`` (โค้ดรถ -> ทะเบียนดิบ) ไว้ให้ ``ingest_besttech_day`` ใช้ผูก
    ทะเบียนให้ concrete_do ต่อ (endpoint นั้นไม่มีทะเบียนติดมาด้วย มีแต่โค้ดรถเปล่าๆ)
    """
    groups: dict[str, list[tuple[str, str | None, dict]]] = {}
    plate_by_code: dict[str, str] = {}

    for row in rows:
        code, plate_raw = _split_vehicle_no(row.get("vehicle_no"))
        if not code:
            continue
        if plate_raw:
            plate_by_code[code] = plate_raw
        plate = normalize_plate(plate_raw or code)
        if not plate:
            continue
        groups.setdefault(plate, []).append((code, plate_raw, row))

    picked: list[dict] = []
    for plate, entries in groups.items():
        codes = {code for code, _, _ in entries}
        if len(codes) > 1:
            # ทะเบียนเดียวผูกหลายโค้ดรถในวันเดียว (เปลี่ยนกล่อง GPS?) — ยังเหลือ record เดียวตามคีย์
            # unique (date_key, vehicle_no) แต่ log ไว้ให้ตรวจสอบย้อนหลังได้
            log.warning(
                "BESTTECH: ทะเบียน %s ผูกกับโค้ดรถหลายตัวในวันเดียวกัน: %s", plate, sorted(codes)
            )

        # ตัดแถวที่ระยะทางเกินจริงทิ้งก่อนเลือก ไม่งั้น "เลือกค่ามากสุด" จะไปหยิบแถวเสียมาพอดี
        plausible = [
            entry
            for entry in entries
            if _to_number(entry[2].get("distance")) <= MAX_PLAUSIBLE_DAILY_KM
        ]
        if len(plausible) < len(entries):
            log.warning(
                "BESTTECH: ทะเบียน %s ตัดแถวระยะทางเกินจริงทิ้ง %s แถว (%s กม.)",
                plate,
                len(entries) - len(plausible),
                [
                    _to_number(entry[2].get("distance"))
                    for entry in entries
                    if _to_number(entry[2].get("distance")) > MAX_PLAUSIBLE_DAILY_KM
                ],
            )
        if plausible:
            code, plate_raw, best = max(plausible, key=lambda entry: _pick_key(entry[2]))
            distance_unavailable = False
        else:
            # ทั้งวันมีแต่แถวเสีย — ยังเก็บ record ไว้ (ไม่งั้นรถคันนี้หายไปทั้งวันแบบเงียบๆ) แต่ตั้ง
            # ระยะทาง = 0 พร้อมธง distance_unavailable ดีกว่าปล่อยเลขไมล์สะสมหลักแสนเข้าไปในรายงาน
            code, plate_raw, best = max(entries, key=lambda entry: _pick_key(entry[2]))
            distance_unavailable = True
            log.warning("BESTTECH: ทะเบียน %s ไม่มีระยะทางที่ใช้ได้เลยในวันนี้", plate)
        rows_of_plate = [row for _, _, row in entries]
        picked.append(
            {
                "vehicle_code": code,
                "plate_raw": plate_raw or code,
                "distance": 0 if distance_unavailable else _to_number(best.get("distance")),
                "distance_unavailable": distance_unavailable,
                "volume": _to_number(best.get("volume")),
                "number_of_job": _to_number(best.get("number_of_job")),
                "start_mileage": best.get("start_mileage"),
                "end_mileage": best.get("end_mileage"),
                "on_duration": _duration_minutes(best.get("on_duration")),
                "on_idle": _duration_minutes(best.get("on_idle")),
                "on_run": _duration_minutes(best.get("on_run")),
                "off_duration": _duration_minutes(best.get("off_duration")),
                "begin_time": best.get("begin_time"),
                "end_time": best.get("end_time"),
                # คนขับมักว่าง — ถ้าแถวที่เลือกไม่มี ใช้ค่าแรกที่ไม่ว่างจากแถวอื่นของคันเดียวกัน
                "driver_code": best.get("driver_code")
                or _first_non_empty(rows_of_plate, "driver_code"),
                "driver_name": best.get("driver_name")
                or _first_non_empty(rows_of_plate, "driver_name"),
                # จำนวนแถวดิบที่ต้นทางส่งมาสำหรับคันนี้ในวันนี้ (>1 = มีแถวซ้ำที่ถูกตัดทิ้ง)
                "source_row_count": len(entries),
            }
        )
    return picked, plate_by_code


class BesttechClient:
    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        timeout: int | None = None,
        retries: int | None = None,
        rate_limit_retries: int | None = None,
    ) -> None:
        self.base_url = (base_url or settings.BESTTECH_BASE_URL).rstrip("/")
        self.api_key = api_key or settings.BESTTECH_API_KEY
        self.timeout = timeout or settings.BESTTECH_TIMEOUT
        self.retries = retries or settings.BESTTECH_RETRIES
        self.rate_limit_retries = rate_limit_retries or settings.BESTTECH_RATE_LIMIT_RETRIES
        self.max_seconds = settings.BESTTECH_MAX_SECONDS
        self.session = requests.Session()

    # ------------------------------------------------------------------ http
    def _post(
        self, path: str, body: dict, timeout: int | None = None, max_seconds: int | None = None
    ) -> dict:
        """ยิง POST พร้อม retry — แยกโควตาของ "error เครือข่าย" กับ "โดน rate-limit" ออกจากกัน.

        ยืนยันจากการยิงจริง: ยิงถี่เกินไปจะได้ ``error.TooManyRequests`` ("คำขอซ้ำกำลังดำเนินการอยู่")
        กลับมาเป็น HTTP 200 ไม่ใช่ HTTP 429 แบบ DTC และต้นทางต้องใช้เวลาราว 30-45 วินาทีกว่าจะ
        รับคำขอถัดไป — backoff แบบ 2**attempt (2,4,8,16s) จึงหมดโควตาก่อนที่ต้นทางจะพร้อม
        ทำให้ backfill ล้มกลางคัน จึงให้ rate-limit มีโควตาของตัวเองและรอนานขึ้น (15s, 30s, 45s,
        แล้วคงที่ 60s)
        """
        last_error: Exception | None = None
        attempt = 0  # โควตาของ error เครือข่าย/พาร์สไม่ได้
        throttled = 0  # โควตาของ error.TooManyRequests
        budget = max_seconds or self.max_seconds
        request_timeout = timeout or self.timeout
        deadline = time.monotonic() + budget

        while attempt < self.retries and throttled < self.rate_limit_retries:
            if time.monotonic() > deadline:
                raise BesttechError(
                    f"{path} ไม่สำเร็จภายใน {budget} วินาที — ต้นทางช้า/ไม่ว่าง"
                ) from last_error
            try:
                response = self.session.post(
                    f"{self.base_url}/{path}",
                    json=body,
                    # ยืนยันจากการยิงจริง: ต้องปล่อยให้ requests ตั้ง Content-Type เป็น
                    # "application/json" เฉยๆ — ถ้าใส่ "; charset=utf-8" ต่อท้ายเองจะได้ HTTP 415
                    # (error_code: InvalidContentType) กลับมาแทน
                    headers={"Authorization": f"Bearer {self.api_key}"},
                    # ไม่ให้ request เดียวกินเกินเวลาที่เหลือ
                    timeout=max(10, min(request_timeout, deadline - time.monotonic())),
                )
                response.raise_for_status()
                payload = response.json()
            except (requests.RequestException, ValueError) as exc:
                attempt += 1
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
                if error_code == "error.TooManyRequests":
                    throttled += 1
                    if throttled >= self.rate_limit_retries:
                        break
                    wait = min(60, 15 * throttled)
                    log.warning(
                        "BESTTECH %s rate-limited (%s/%s) — retrying in %ss",
                        path,
                        throttled,
                        self.rate_limit_retries,
                        wait,
                    )
                    time.sleep(wait)
                    continue
                raise BesttechError(f"{path} returned {error_code}: {payload.get('msg')}")
            return payload

        if throttled >= self.rate_limit_retries:
            raise BesttechError(
                f"{path} ถูก rate-limit ติดกัน {throttled} ครั้ง — ต้นทางยังไม่ว่าง"
            )
        raise BesttechError(f"{path} failed after {self.retries} attempts") from last_error

    # --------------------------------------------------------------- service
    def get_vehicle_daily_raw(self, start_day: date, end_day: date) -> list[dict]:
        """POST /concrete_vehicle_daily — ดิบๆ (คันหนึ่งอาจได้หลายแถวซ้ำ/คาบเกี่ยวกันในวันเดียว)."""
        body = {"start_date": start_day.isoformat(), "end_date": end_day.isoformat()}
        payload = self._post(
            "concrete_vehicle_daily", body,
            timeout=settings.BESTTECH_SLOW_TIMEOUT, max_seconds=settings.BESTTECH_SLOW_TIMEOUT,
        )
        return payload.get("info") or []

    def get_vehicle_daily_report(self, day: date) -> tuple[list[dict], dict[str, str]]:
        """รายงานสรุปการวิ่งรถ 1 วัน — เหลือ 1 record ต่อทะเบียน (เลือกแถวที่ระยะทางมากที่สุด).

        คืนคู่กับ ``plate_by_code`` เพื่อให้ ``get_do_report`` ของวันเดียวกันผูกทะเบียนได้
        """
        rows = self.get_vehicle_daily_raw(day, day)
        return pick_vehicle_daily(rows)

    def get_do_raw(
        self,
        start_day: date,
        end_day: date,
        start_time: str = "00:00:00",
        end_time: str = "23:59:59",
    ) -> list[dict]:
        """POST /concrete_do — 1 แถวต่อ 1 ใบ (``do_no``) อยู่แล้ว; แต่ละแถวมี ``doc_date`` บอกวัน."""
        body = {
            "start_date": start_day.isoformat(),
            "end_date": end_day.isoformat(),
            "start_time": start_time,
            "end_time": end_time,
        }
        payload = self._post(
            "concrete_do", body,
            timeout=settings.BESTTECH_SLOW_TIMEOUT, max_seconds=settings.BESTTECH_SLOW_TIMEOUT,
        )
        return payload.get("info") or []

    def get_do_report(
        self, day: date, start_time: str = "00:00:00", end_time: str = "23:59:59"
    ) -> list[dict]:
        """ใบส่งคอนกรีตของวันเดียว."""
        return self.get_do_raw(day, day, start_time, end_time)


    # ------------------------------------------------- BestTransport API (track/history)
    def get_track(self) -> list[dict]:
        """POST /track — รถทุกคันของ key พร้อมตำแหน่ง/เลขไมล์ล่าสุด (ตอบราว 3 วินาที).

        ใช้เป็น "รายชื่อรถ" ก่อนยิง /history ทีละคัน — vehicle_no ที่ได้เป็นรูปแบบเดียวกับ
        concrete_vehicle_daily ("ME093 (71-9469 สบ.)") และต้องส่งกลับไปตรงตัวเป๊ะ
        """
        payload = self._post("track", {})
        return (payload.get("info") or {}).get("vehicles") or []

    def get_history(self, vehicle_no: str, day: date) -> list[dict]:
        """POST /history — จุด GPS ของรถ 1 คันใน 1 วัน (ต้นทางจำกัดไม่เกิน 24 ชม./request)."""
        body = {
            "vehicle_no": vehicle_no,
            "start_time": f"{day.isoformat()} 00:00:00",
            "end_time": f"{day.isoformat()} 23:59:59",
        }
        payload = self._post("history", body)
        return (payload.get("info") or {}).get("points") or []

    def get_history_all(self, start: datetime, end: datetime) -> list[dict]:
        """POST /history_all — จุด GPS ของรถทุกคันในช่วงไม่เกิน 1 ชม. (ตอบราว 9 วินาที)."""
        body = {
            "start_time": start.strftime("%Y-%m-%d %H:%M:%S"),
            "end_time": end.strftime("%Y-%m-%d %H:%M:%S"),
        }
        payload = self._post("history_all", body)
        return (payload.get("info") or {}).get("vehicles") or []

    def get_vehicle_daily_from_history(self, day: date) -> list[dict]:
        """ระยะทางรายวันจากเลขไมล์ของ /history (ทีละคัน) — ใช้แทน concrete_vehicle_daily.

        ยืนยันจากการยิงจริง 2026-12-02:
        - concrete_vehicle_daily ใช้เวลาราว 340 วินาทีต่อวัน (เกิน timeout เดิม → request ค้างฝั่ง
          ต้นทาง → ทุกคำขอถัดไปของ key โดน error.TooManyRequests ข้อมูลหายตั้งแต่ 2026-11-02)
        - เลขไมล์สูงสุด−ต่ำสุดของวันจาก /history ตรงกับ distance ของ concrete_vehicle_daily ทุกคัน
          ที่ตรวจ (2026-10-30)
        - /history_all (ทุกคันทีละ 1 ชม.) ถูกล็อกทั้ง endpoint ด้วย error.TooManyRequests นานกว่า
          35 นาทีหลังยิงไม่กี่ครั้ง จึงไม่ใช้
        - /history ทีละคันผ่านทุกครั้งเมื่อเว้น 10 วินาที (เว้น 0.3–5 วินาทีโดน rate-limit) →
          ~140 คัน x ~11 วินาที ≈ 25 นาทีต่อวัน

        คืนแถวรูปแบบเดียวกับ concrete_vehicle_daily เพื่อให้ ``pick_vehicle_daily`` /
        ``map_vehicle_daily`` ใช้ต่อได้โดยไม่ต้องแก้
        """
        rows: list[dict] = []
        vehicles = [v.get("vehicle_no") for v in self.get_track() if v.get("vehicle_no")]
        for index, vehicle_no in enumerate(vehicles):
            if index:
                time.sleep(settings.BESTTECH_HISTORY_PAUSE)
            summary = summarize_points(self.get_history(vehicle_no, day))
            if summary is not None:
                rows.append({"vehicle_no": vehicle_no, "date": day.isoformat(), **summary})
        return rows


# รถโม่วิ่งไม่ถึงค่านี้ระหว่าง 2 จุดที่ติดกัน — เลขไมล์ที่กระโดดเร็วกว่านี้คือกล่องรีเซ็ต/ค่าเสีย
_MAX_POINT_SPEED_KMH = 150
# ช่องว่างระหว่างจุดที่ยาวกว่านี้ (สัญญาณหาย) ไม่นับเป็นเวลาเครื่องติด
_MAX_POINT_GAP_MINUTES = 10


def _hhmm(minutes: float) -> str:
    minutes = int(round(minutes))
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


def summarize_points(points: list[dict]) -> dict | None:
    """จุด GPS 1 วันของรถ 1 คัน -> สรุปแบบ concrete_vehicle_daily (distance/mileage/เวลา).

    ระยะทาง = ผลรวมเลขไมล์ที่เพิ่มขึ้นระหว่างจุดที่ติดกัน (เท่ากับ สูงสุด−ต่ำสุด เมื่อเลขไมล์ปกติ)
    โดยข้ามช่วงที่เลขไมล์ถอยหลังหรือกระโดดเร็วเกิน ``_MAX_POINT_SPEED_KMH`` — กันกล่องรีเซ็ต
    เลขไมล์เป็น 0 แล้วได้ระยะทางหลักแสนแบบที่เคยเจอใน concrete_vehicle_daily
    """
    readings = []
    for point in points:
        when = _to_datetime(point.get("gps_time"))
        odometer = _to_number(point.get("odometer"))
        if when is None or odometer <= 0 or point.get("valid") == 0:
            continue
        readings.append((when, float(odometer), point))
    if not readings:
        return None
    readings.sort(key=lambda r: r[0])

    distance = 0.0
    # เทียบกับ "ค่าล่าสุดที่เชื่อถือได้" ไม่ใช่จุดก่อนหน้า — จุดเสียจุดเดียว (เลขไมล์พุ่ง/ตกแล้วกลับ)
    # จะถูกข้ามไปโดยไม่ทำให้ระยะทางช่วงหลังจากนั้นหายไปด้วย
    base_time, base_odometer = readings[0][0], readings[0][1]
    for when, odometer, _ in readings[1:]:
        delta = odometer - base_odometer
        hours = (when - base_time).total_seconds() / 3600
        if delta < 0 or hours <= 0 or delta / hours > _MAX_POINT_SPEED_KMH:
            continue
        distance += delta
        base_time, base_odometer = when, odometer

    run_minutes = idle_minutes = 0.0
    for (t0, _, p0), (t1, _, _) in zip(readings, readings[1:]):
        minutes = (t1 - t0).total_seconds() / 60
        if 0 < minutes <= _MAX_POINT_GAP_MINUTES and str(p0.get("engine") or "").upper() == "ON":
            if _to_number(p0.get("speed")) > 0:
                run_minutes += minutes
            else:
                idle_minutes += minutes

    moving = [r for r in readings if _to_number(r[2].get("speed")) > 0]
    return {
        "distance": round(distance, 2),
        "start_mileage": readings[0][1],
        "end_mileage": base_odometer,
        "begin_time": (moving[0][0] if moving else readings[0][0]).strftime("%Y-%m-%d %H:%M:%S"),
        "end_time": (moving[-1][0] if moving else readings[-1][0]).strftime("%Y-%m-%d %H:%M:%S"),
        "on_duration": _hhmm(run_minutes + idle_minutes),
        "on_idle": _hhmm(idle_minutes),
        "on_run": _hhmm(run_minutes),
        "driver_code": readings[-1][2].get("driver_code") or None,
    }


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
    """Picked per-vehicle-per-day row (จาก ``pick_vehicle_daily``) -> ``drivinglog_besttech`` document."""
    document = _vehicle_daily_text_fields(record, day, master)
    # --- number ---
    document.update(
        {
            "distance_km": _round2(record.get("distance")),
            "start_mileage_km": _to_number(record.get("start_mileage")),
            "end_mileage_km": _to_number(record.get("end_mileage")),
            "volume": _to_number(record.get("volume")),
            "number_of_job": _to_number(record.get("number_of_job")),
            # หน่วยนาที — ค่าของแถวที่ถูกเลือก (แปลงจาก "HH:MM" ที่ต้นทางส่งมา) ไม่ใช่ผลรวม
            "engine_on_minutes": _to_number(record.get("on_duration")),
            "engine_idle_minutes": _to_number(record.get("on_idle")),
            "engine_run_minutes": _to_number(record.get("on_run")),
            # ⚠️ ความหมายไม่ยืนยันจากผู้ให้บริการ (ดูคอมเมนต์บนสุดของไฟล์)
            "engine_off_minutes": _to_number(record.get("off_duration")),
            # จำนวนแถวดิบที่ต้นทางส่งมาสำหรับคันนี้ในวันนี้ (>1 = มีแถวซ้ำที่ถูกตัดทิ้ง)
            "source_row_count": _to_number(record.get("source_row_count")),
            # True = ต้นทางส่งมาแต่แถวเสีย (distance = เลขไมล์สะสม) วันนั้นจึงไม่มีระยะทางที่ใช้ได้
            "distance_unavailable": bool(record.get("distance_unavailable")),
            "driver_code": record.get("driver_code") or None,
            "driver_name": record.get("driver_name") or None,
        }
    )
    # --- date --- (ช่วงเวลาของแถวที่ถูกเลือก — เวลาท้องถิ่น Asia/Bangkok)
    document.update(
        {
            "begin_time": _to_datetime(record.get("begin_time")),
            "end_time": _to_datetime(record.get("end_time")),
            "date": to_bson_datetime(day),
        }
    )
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
