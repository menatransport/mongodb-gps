"""Enrich GPS rows with vehicle attributes from ``master_data.vehicle_master``.

จับคู่ด้วย "ทะเบียนรถ" ตรงๆ — ทั้งสองฝั่งใช้รูปแบบ ``สบ.xx-xxxx`` เหมือนกัน
(GPS ผ่าน ``utils.plate.normalize_plate``, master เก็บรูปแบบนี้อยู่แล้ว 829/980 รายการ)

โหลดทั้ง collection เข้า memory ครั้งเดียวต่อการรัน 1 รอบ (~980 รายการ) แล้วค่อย
lookup ทีละคัน — เร็วกว่าและกิน connection น้อยกว่ายิงทีละ query
"""

import logging

from app.mongodb import get_client
from app.utils.plate import canonical_letter_plate

log = logging.getLogger(__name__)

MASTER_DB = "master_data"
MASTER_COLLECTION = "vehicle_master"

# ฟิลด์จาก vehicle_master ที่ดึงมาแปะใน GPS document
#   branch — สาขาที่รถสังกัด เช่น "สระบุรี", "ลาดกระบัง", "ขอนแก่น", "DIST"
#   brand  — ยี่ห้อรถ เช่น "HINO", "ISUZU", "FAW"
#   fleet  — กลุ่มงาน/ฟลีทที่รถวิ่งอยู่ เช่น "Cpac ML", "Asia MS"
#   plant  — โรงงาน/หน่วยงานต้นสังกัด เช่น "BW01", "CJ บางปะกง"
MASTER_FIELDS = ("branch", "brand", "fleet", "plant")

# ค่าที่ถือว่า "ไม่มีข้อมูล" ใน master — แปลงเป็น None เพื่อไม่ให้ปนกับค่าจริง
_BLANK_VALUES = {"", "-", None}


def _clean(value) -> str | None:
    if isinstance(value, str):
        value = value.strip()
    return None if value in _BLANK_VALUES else value


class VehicleMasterLookup:
    """แผนที่ ``ทะเบียน -> {branch, brand, fleet, plant}`` โหลดครั้งเดียวแล้วใช้ซ้ำ."""

    def __init__(self, client=None) -> None:
        source = (client or get_client())[MASTER_DB][MASTER_COLLECTION]
        projection = {"_id": 0, "plate": 1, **{f: 1 for f in MASTER_FIELDS}}

        self._by_plate: dict[str, dict] = {}
        for row in source.find({}, projection):
            plate = (row.get("plate") or "").strip()
            if plate:
                fields = {f: _clean(row.get(f)) for f in MASTER_FIELDS}
                self._by_plate[plate] = fields
                # master เก็บทะเบียนตัวอักษรแบบเว้นวรรค ("กว 4506") แต่ GPS ผ่าน
                # normalize_plate ได้ "กว-4506" — ลงทะเบียนรูปแบบนั้นไว้ด้วยให้จับคู่เจอ
                letter = canonical_letter_plate(plate)
                if letter:
                    self._by_plate.setdefault(letter, fields)

        # ทะเบียนที่หาใน master ไม่เจอระหว่างการรันรอบนี้ — ใช้รายงานให้คนดูแลข้อมูลตามเก็บ
        self.unmatched_plates: set[str] = set()
        log.info("Loaded %s vehicles from %s.%s", len(self._by_plate), MASTER_DB, MASTER_COLLECTION)

    def get(self, plate: str | None) -> dict:
        """คืน 4 ฟิลด์เสมอ — ถ้าไม่เจอใน master จะได้ ``None`` ทุกตัว

        จงใจใส่ key ครบทุกครั้งเพื่อให้ทุก document มีโครงสร้างเหมือนกัน
        query แบบ ``{branch: null}`` จึงหารถที่ยังไม่มีข้อมูล master ได้
        """
        matched = self._by_plate.get(plate or "")
        if matched is None:
            if plate:
                self.unmatched_plates.add(plate)
            return {field: None for field in MASTER_FIELDS}
        return dict(matched)

    def __len__(self) -> int:
        return len(self._by_plate)
