"""NOSTRA — คำนวณระยะทางรายวันจาก snapshot odometer ใน ``nostra.currentLocation``.

ต่างจากแหล่งอื่น (SONGDEE/HINO/DTC/BESTTECH) ตรงที่ไม่มี REST API ภายนอก — อ่านข้อมูลตรงจาก
MongoDB db ``nostra`` collection ``currentLocation`` (อยู่ cluster เดียวกับ ``MONGO_URI``)

``currentLocation`` ชื่อสื่อว่าเป็น "ตำแหน่งปัจจุบัน" แต่จากข้อมูลจริงคือ snapshot รายวัน: มี cron
ฝั่ง nostra เขียน 1 เอกสารต่อคันทุกวัน เวลาประมาณ 01:21 น. เวลาไทย (ยืนยันจากข้อมูลจริง:
``snapshot_time`` ของรถแต่ละคันกระจายเป็นรายวันสม่ำเสมอ ~18:21 UTC = 01:21 Asia/Bangkok ของ
วันถัดไป) แต่ละเอกสารเก็บ ``mileage`` สะสม (หน่วยเมตร — ยืนยันจากขนาดตัวเลขตัวอย่าง เช่น
392247837.0 = ~392,248 กม. สะสม ซึ่งสมเหตุสมผลกับ odometer สะสมของรถบรรทุกที่ใช้งานมาหลายปี
ถ้าเป็นหน่วยกิโลเมตรตรงๆ ตัวเลขจะเกินจริงมาก) ณ ช่วงต้นของวันนั้น (บันทึกตอนตี 1 กว่า แทบไม่มี
การวิ่งเพิ่มระหว่างเที่ยงคืน-ตี 1)

ดังนั้นระยะทางที่วิ่งจริงในวัน D = mileage(snapshot ของวัน D+1) - mileage(snapshot ของวัน D)
ตรงตามที่ระบุไว้ใน jobs/daily_nostra.py เดิม: "mileag ของข้อมูลถัดมา - mileag ของข้อมูลก่อนหน้า"
— ถ้าต้องการระยะทางของ "เมื่อวาน" (D = เมื่อวาน) จะใช้ mileage(snapshot ของ "วันนี้") -
mileage(snapshot ของ "เมื่อวาน") พอดี

รถบางคันอาจไม่มี snapshot ครบทั้งสองวัน (GPS ขาดหาย/รถถูกปลดระวาง) — ``get_daily_distance``
จะข้ามคันนั้นไปเงียบๆ (ไม่ error) เพราะคำนวณระยะทางไม่ได้โดยไม่มีทั้งสองจุดอ้างอิง
"""

import logging
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from pymongo import MongoClient

from app.config import settings
from app.mongodb import get_client
from app.services.vehicle_master import MASTER_FIELDS, VehicleMasterLookup
from app.utils.dates import date_key, month_key, to_bson_datetime
from app.utils.plate import is_normalized, normalize_plate

log = logging.getLogger(__name__)

SOURCE = "nostra"

_TZ = ZoneInfo(settings.TIMEZONE)

# บางคัน mileage ค้างตัวเลขเดิมยาวนาน (กล่อง GPS/NOSTRA เสีย ไม่ได้แปลว่ารถจอดจริง) —
# ถ้าค้างต่อเนื่องอย่างน้อย FROZEN_LOOKBACK_DAYS วัน (มี snapshot ครอบคลุมพอจะเชื่อได้ว่าค้างจริง
# ไม่ใช่แค่ข้อมูลขาดหาย) ให้ตัดคันนั้นออกจากผลลัพธ์รายวัน — เมื่อกล่องกลับมาใช้ได้ mileage จะขยับ
# อีกครั้ง คันนั้นก็จะหลุดออกจากเงื่อนไขนี้เองโดยไม่ต้องแก้โค้ด
FROZEN_LOOKBACK_DAYS = 30
FROZEN_MIN_SNAPSHOTS = 20


def _to_number(value: Any) -> float | int:
    if value is None or value == "":
        return 0
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0
    return int(number) if number.is_integer() else number


def _day_window(day: date) -> tuple[datetime, datetime]:
    start = datetime(day.year, day.month, day.day, tzinfo=_TZ)
    return start, start + timedelta(days=1)


class NostraClient:
    def __init__(self, client: MongoClient | None = None) -> None:
        self._client = client or get_client()

    def _collection(self):
        return self._client[settings.NOSTRA_DB][settings.NOSTRA_COLLECTION]

    def _snapshot_map(self, window_start: datetime, window_end: datetime) -> dict[int, dict]:
        """1 เอกสารล่าสุดต่อคัน ภายในช่วงเวลาที่กำหนด (เผื่อมี snapshot ซ้ำในวันเดียวกัน)"""
        pipeline = [
            {"$match": {"snapshot_time": {"$gte": window_start, "$lt": window_end}}},
            {"$sort": {"snapshot_time": 1}},
            {
                "$group": {
                    "_id": "$vehicleId",
                    "mileage": {"$last": "$mileage"},
                    "vehicleLicense": {"$last": "$vehicleLicense"},
                }
            },
        ]
        return {doc["_id"]: doc for doc in self._collection().aggregate(pipeline)}

    def _frozen_vehicle_ids(self, as_of_end: datetime) -> set[int]:
        """Vehicle IDs whose mileage hasn't moved at all in the FROZEN_LOOKBACK_DAYS days
        ending at ``as_of_end`` — presumed stuck GPS box, not a real 0-km day."""
        window_start = as_of_end - timedelta(days=FROZEN_LOOKBACK_DAYS)
        pipeline = [
            {"$match": {"snapshot_time": {"$gte": window_start, "$lt": as_of_end}}},
            {
                "$group": {
                    "_id": "$vehicleId",
                    "min_mileage": {"$min": "$mileage"},
                    "max_mileage": {"$max": "$mileage"},
                    "count": {"$sum": 1},
                }
            },
            {
                "$match": {
                    "count": {"$gte": FROZEN_MIN_SNAPSHOTS},
                    "$expr": {"$eq": ["$min_mileage", "$max_mileage"]},
                }
            },
        ]
        return {doc["_id"] for doc in self._collection().aggregate(pipeline)}

    def get_daily_distance(self, day: date) -> list[dict]:
        """ระยะทางรายวันของทุกคัน — คู่ snapshot(D) กับ snapshot(D+1) ของแต่ละคัน

        คืน 1 record ต่อคันที่มี snapshot ครบทั้งสองวันเท่านั้น (คันที่ GPS ขาดหายไปวันใดวันหนึ่ง
        จะถูกข้ามไป เพราะคำนวณระยะทางไม่ได้)
        """
        day_start, day_end = _day_window(day)
        next_start, next_end = _day_window(day + timedelta(days=1))

        start_map = self._snapshot_map(day_start, day_end)
        end_map = self._snapshot_map(next_start, next_end)

        vehicle_ids = set(start_map) & set(end_map)
        skipped = (set(start_map) | set(end_map)) - vehicle_ids
        if skipped:
            log.info(
                "NOSTRA: %s vehicle(s) missing a snapshot for %s or %s — skipped",
                len(skipped),
                date_key(day),
                date_key(day + timedelta(days=1)),
            )

        frozen_ids = self._frozen_vehicle_ids(next_end) & vehicle_ids
        if frozen_ids:
            log.info(
                "NOSTRA: %s vehicle(s) frozen mileage for >= %s days — excluded from %s",
                len(frozen_ids),
                FROZEN_LOOKBACK_DAYS,
                date_key(day),
            )
        vehicle_ids -= frozen_ids

        rows: list[dict] = []
        for vehicle_id in vehicle_ids:
            start_doc = start_map[vehicle_id]
            end_doc = end_map[vehicle_id]
            rows.append(
                {
                    "vehicle_id": vehicle_id,
                    "vehicle_license": end_doc.get("vehicleLicense") or start_doc.get("vehicleLicense"),
                    "start_mileage": start_doc.get("mileage"),
                    "end_mileage": end_doc.get("mileage"),
                }
            )
        return rows


# --------------------------------------------------------------------- mapping
def _text_fields(record: dict, day: date, master: VehicleMasterLookup | None = None) -> dict:
    plate = normalize_plate(record.get("vehicle_license"))
    vehicle = master.get(plate) if master else {f: None for f in MASTER_FIELDS}
    return {
        "vehicle_no": plate,
        "branch": vehicle["branch"],
        "brand": vehicle["brand"],
        "fleet": vehicle["fleet"],
        "plant": vehicle["plant"],
        "nostra_vehicle_id": record.get("vehicle_id"),
        "date_key": date_key(day),
        "etl_months": month_key(day),
        "source": SOURCE,
        # ใช้ภายในตอน ingest เพื่อนับทะเบียนที่แปลงไม่สำเร็จ — ถูก pop ทิ้งก่อนเขียนลง DB
        "plate_normalized": is_normalized(plate),
    }


def map_daily_distance(
    record: dict, day: date, master: VehicleMasterLookup | None = None
) -> dict:
    """Per-vehicle mileage-diff row (จาก ``get_daily_distance``) -> ``drivinglog_nostra`` document.

    เอกสารตั้งใจให้กระชับที่สุด (ตามที่ขอ) — มีแค่ระยะทางรายวัน ไม่มีฟิลด์อื่นแบบแหล่ง GPS อื่นๆ
    """
    document = _text_fields(record, day, master)

    distance_m = _to_number(record.get("end_mileage")) - _to_number(record.get("start_mileage"))
    # ⚠️ กันค่าติดลบจาก odometer/กล่อง GPS รีเซ็ตผิดปกติ (พบไม่บ่อย) — clamp เป็น 0 แทนค่าติดลบ
    if distance_m < 0:
        distance_m = 0

    document.update(
        {
            "distance_km": round(distance_m / 1000, 2),
            "date": to_bson_datetime(day),
        }
    )
    return document
