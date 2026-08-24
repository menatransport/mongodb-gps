"""DTC (gps.dtc.co.th) web service API client and document mapping.

Endpoints used (SRS "เอกสารออกแบบเว็บเซอร์วิส ... gps.dtc.co.th" ข้อ 3.1 / 3.7)
    POST {DTC_BASE_URL}/getVehicleMaster        — มาสเตอร์รถ (ใช้เอา license_plate ผูกกับ gps_id)
    POST {DTC_BASE_URL}/getSummaryTripReport    — รายงานสรุปข้อมูลการเดินทางรายวัน ต่อคัน

ทุก request แนบ ``api_token_key`` ไปใน body ตรงๆ (ไม่มีขั้นตอน login แยกต่างหากแบบ SONGDEE/HINO)
response หุ้มด้วย envelope เดียวกันเสมอ: ``{error, status, message, count, data}``.

``getSummaryTripReport`` คืนข้อมูลเป็นรายคัน (``gps_id``/``truck_name``) แต่ละคันมี ``data_list``
เป็น array ของแถวรายวัน (``report_date`` + ตัวนับต่างๆ) — เพราะ endpoint นี้รับช่วงวันที่ได้กว้างกว่า
1 วัน ส่วน ``get_daily_report`` ด้านล่าง flatten ให้เหลือ 1 record ต่อคันต่อวันสำหรับ ingest รายวัน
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

SOURCE = "dtc"

# document["events"] — ตัวนับพฤติกรรม/เหตุการณ์รายวัน จาก getSummaryTripReport (ข้อ 3.7 ของ SRS)
# ทุกค่าเป็น "จำนวนครั้ง ต่อรถ 1 คัน ต่อ 1 วัน" เหมือนกับ events ของ hino.py / driving ของ songdee.py
_EVENTS = {
    "count_of_no_slash_card": "no_card_swipe",          # ขับรถโดยผู้ใช้ไม่แสดงตน (ไม่รูดบัตร)
    "count_of_drive_overtime4hr": "drive_overtime_4hr", # ขับต่อเนื่องเกิน 4 ชั่วโมง
    "count_of_drive_overtime8hr": "drive_overtime_8hr", # ขับต่อเนื่องเกิน 8 ชั่วโมง
    "count_of_stop": "stop",                            # จอดรถดับเครื่อง
    "count_of_idling": "idling",                        # จอดรถไม่ดับเครื่อง
    "count_of_idling_over_time_limit": "idling_over_limit",       # จอดไม่ดับเครื่องเกินเวลาที่กำหนด
    "count_of_overspeed": "overspeed",                  # ความเร็วเกินกำหนด
    "count_of_overspeed_over_time_limit": "overspeed_over_limit", # ความเร็วเกินกำหนด เกินระยะเวลาที่ตั้งไว้
    "count_of_hd": "harsh_brake",                       # เบรกกะทันหัน
    "count_of_ha": "harsh_accel",                       # ออกตัว/เร่งกะทันหัน
    "count_of_use_batt": "use_battery",                 # ใช้แบตเตอรี่ของอุปกรณ์ (ไฟรถดับ/หลุด)
    "count_of_hazard_status": "hazard_status",          # แจ้งเตือนความเร็วเกินภายในจุดเสี่ยง
    "count_of_overspeed_in_hazard": "overspeed_in_hazard",  # ความเร็วเกินภายในจุดเสี่ยง
    "count_of_pto1": "pto1",
    "count_of_pto2": "pto2",
    "count_of_pto3": "pto3",
    "count_of_pto4": "pto4",
    "count_of_pto5": "pto5",
    "count_of_pto6": "pto6",
    "count_of_pto7": "pto7",
    # ไม่มีอยู่ในเอกสาร SRS ข้อ 3.7 แต่ API จริงส่งมาด้วยเสมอ — จำนวนครั้งที่สวิตช์กุญแจ (ignition)
    "count_of_ignition": "ignition",
}


class DtcError(RuntimeError):
    """Raised when the DTC web service fails or answers with ``error: true``."""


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


class DtcClient:
    def __init__(
        self,
        base_url: str | None = None,
        api_token_key: str | None = None,
        timeout: int | None = None,
        retries: int | None = None,
    ) -> None:
        self.base_url = (base_url or settings.DTC_BASE_URL).rstrip("/")
        self.api_token_key = api_token_key or settings.DTC_API_TOKEN_KEY
        self.timeout = timeout or settings.DTC_TIMEOUT
        self.retries = retries or settings.DTC_RETRIES
        self.session = requests.Session()

    # ------------------------------------------------------------------ http
    def _post(self, path: str, body: dict) -> dict:
        last_error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            try:
                response = self.session.post(
                    f"{self.base_url}/{path}",
                    json=body,
                    headers={"Content-Type": "application/json; charset=utf-8"},
                    timeout=self.timeout,
                )
                response.raise_for_status()
                payload = response.json()
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                wait = 2**attempt
                log.warning(
                    "DTC %s attempt %s/%s failed: %s — retrying in %ss",
                    path,
                    attempt,
                    self.retries,
                    exc,
                    wait,
                )
                if attempt < self.retries:
                    time.sleep(wait)
                continue

            if payload.get("error"):
                raise DtcError(f"{path} returned error: {payload.get('message')}")
            return payload
        raise DtcError(f"{path} failed after {self.retries} attempts") from last_error

    # --------------------------------------------------------------- service
    def get_vehicle_master(self) -> list[dict]:
        """POST /getVehicleMaster — ใช้เอา ``license_plate`` มาผูกกับ ``gps_id`` เท่านั้น."""
        payload = self._post("getVehicleMaster", {"api_token_key": self.api_token_key})
        return payload.get("data") or []

    def get_plate_lookup(self) -> dict[str, str | None]:
        """``gps_id -> ทะเบียนรถที่ใช้ได้จริง`` จาก getVehicleMaster.

        ยืนยันจากข้อมูลจริงของลูกค้า: รถบางคันยังไม่ได้กรอกทะเบียนในระบบ DTC ฝั่งเดียวกันนี้
        เอง ทำให้ ``license_plate`` ถูกใส่ค่าเดียวกับ ``gps_id`` แทนค่าว่าง (ไม่ใช่ทะเบียนจริง)
        กรณีนั้น fallback ไปใช้ ``vehicle_name`` แทน — ค่านั้นเป็นเลขทะเบียนอยู่แล้วในข้อมูลจริง
        """
        lookup: dict[str, str | None] = {}
        for vehicle in self.get_vehicle_master():
            gps_id = vehicle.get("gps_id")
            if not gps_id:
                continue
            license_plate = vehicle.get("license_plate")
            if license_plate and license_plate != gps_id:
                lookup[gps_id] = license_plate
            else:
                lookup[gps_id] = vehicle.get("vehicle_name")
        return lookup

    def get_summary_trip_report(
        self, start_period: str, end_period: str, gps_list: list[str] | None = None
    ) -> list[dict]:
        """POST /getSummaryTripReport — ผลลัพธ์เป็นรายคัน แต่ละคันมี ``data_list`` (รายวัน)."""
        body = {
            "api_token_key": self.api_token_key,
            "start_period": start_period,
            "end_period": end_period,
            "gps_list": gps_list or [],
        }
        payload = self._post("getSummaryTripReport", body)
        return payload.get("data") or []

    def get_range_report(
        self, start_day: date, end_day: date, gps_list: list[str] | None = None
    ) -> list[dict]:
        """รายงานสรุปการเดินทางของ ``start_day..end_day`` (inclusive) — flatten เป็น 1
        record ต่อคันต่อวัน (แต่ละ record มี ``report_date`` ติดมาด้วย).

        ``getSummaryTripReport`` รับช่วงวันที่กว้างได้ในคำขอเดียว (คืน ``data_list`` เป็น
        array รายวันต่อคัน) — ใช้เมธอดนี้สำหรับ backfill หลายวันเพื่อลดจำนวนครั้งที่ยิง API
        ให้น้อยที่สุด เพราะผู้ให้บริการจำกัดไว้ที่ 3 requests/นาที/IP (HTTP 429) และขู่ระงับ
        บัญชีถ้าเกินโควตาที่กำหนด (HTTP 423) — ดู ``app/services/ingest.ingest_dtc_range``
        ซึ่งเรียกเมธอดนี้เป็นก้อนใหญ่แทนการวนยิงทีละวันแบบ HINO/THAI TRACKING
        """
        start_period = f"{start_day.isoformat()} 00:00:00"
        end_period = f"{end_day.isoformat()} 23:59:59"
        vehicles = self.get_summary_trip_report(start_period, end_period, gps_list)

        rows: list[dict] = []
        for vehicle in vehicles:
            gps_id = vehicle.get("gps_id")
            truck_name = vehicle.get("truck_name")
            for daily in vehicle.get("data_list") or []:
                # ยืนยันจาก response จริง: บางคีย์มีช่องว่างต่อท้ายปนมา
                # (เช่น "ecu_fuel_amount ", "count_of_driver ") ต่างจากที่เอกสาร SRS สะกดไว้ —
                # ตัดช่องว่างทิ้งตรงนี้ที่เดียว กันไม่ให้โค้ด mapping ต้องเดาชื่อคีย์หลายแบบ
                cleaned = {str(k).strip(): v for k, v in daily.items()}
                rows.append({"gps_id": gps_id, "truck_name": truck_name, **cleaned})
        return rows

    def get_daily_report(self, day: date, gps_list: list[str] | None = None) -> list[dict]:
        """รายงานสรุปการเดินทาง 1 วัน — flatten เหลือ 1 record ต่อคันต่อวัน.

        ส่งช่วงเวลาแคบแค่วันเดียว (00:00:00–23:59:59) ดังนั้น ``data_list`` ของแต่ละคัน
        ควรมีแค่ 1 รายการ แต่กันไว้ว่าผู้ให้บริการอาจคืนมาหลายวัน — กรองด้วย ``report_date``
        ให้เหลือเฉพาะวันที่ขอจริงๆ
        """
        target = day.isoformat()
        rows = self.get_range_report(day, day, gps_list)
        return [r for r in rows if not r.get("report_date") or r.get("report_date") == target]


# --------------------------------------------------------------------- mapping
# ลำดับฟิลด์ในทุก document จัดกลุ่มตามชนิดข้อมูล: text → number → date
# (ingest จะเขียนทับทั้ง document ทุกครั้ง ลำดับนี้จึงคงอยู่จริงใน MongoDB — เหมือน hino.py/songdee.py)


def _text_fields(record: dict, day: date, master: VehicleMasterLookup | None = None) -> dict:
    # license_plate มาจาก getVehicleMaster (ผูกไว้ล่วงหน้าตอน ingest ด้วย gps_id) —
    # ตกไป fallback เป็น truck_name เผื่อรถบางคันไม่มี license_plate ใน master ของ DTC เอง
    raw_plate = record.get("license_plate") or record.get("truck_name")
    plate = normalize_plate(raw_plate)
    vehicle = master.get(plate) if master else {f: None for f in MASTER_FIELDS}
    return {
        "vehicle_no": plate,
        "branch": vehicle["branch"],
        "brand": vehicle["brand"],
        "fleet": vehicle["fleet"],
        "plant": vehicle["plant"],
        "gps_id": record.get("gps_id"),
        "dtc_truck_name": record.get("truck_name"),
        "date_key": date_key(day),
        "etl_months": month_key(day),
        "source": SOURCE,
        # ใช้ภายในตอน ingest เพื่อนับทะเบียนที่แปลงไม่สำเร็จ — ถูก pop ทิ้งก่อนเขียนลง DB
        "plate_normalized": is_normalized(plate),
    }


def map_summary_trip(
    record: dict, day: date, master: VehicleMasterLookup | None = None
) -> dict:
    """Raw daily summary-trip row -> ``drivinglog_dtc`` document."""
    events = _group(record, _EVENTS)

    document = _text_fields(record, day, master)
    # --- number ---
    document.update(
        {
            "distance_km": _to_number(record.get("distance")),
            # "fuel_amount" คือค่าน้ำมันจริงจากเซนเซอร์ถัง (มีค่าแม้รถไม่มี ECU) — ใช้เป็นค่าหลัก
            "fuel_amount_liters": _to_number(record.get("fuel_amount")),
            # "ecu_fuel_amount"/"ecu_fuel_consumption" มาจาก ECU เท่านั้น — เป็น 0 เสมอสำหรับรถที่
            # ไม่ได้เชื่อมต่ออุปกรณ์กับระบบ ECU (ยืนยันจากข้อมูลจริง)
            "ecu_fuel_amount_liters": _to_number(record.get("ecu_fuel_amount")),
            "fuel_consumption_km_per_liter": _to_number(record.get("ecu_fuel_consumption")),
            "driver_count": _to_number(record.get("count_of_driver")),
            # หน่วยนาที ตามเอกสาร SRS ข้อ 3.7 (total_run_time / total_idle_time)
            "run_time_minutes": _to_number(record.get("total_run_time")),
            "idle_time_minutes": _to_number(record.get("total_idle_time")),
            "gps_loss_count": _to_number(record.get("count_of_gps_loss")),
            "events": events,  # ดูคำอธิบายแต่ละตัวที่ตาราง _EVENTS
        }
    )
    # --- date ---
    document.update({"date": to_bson_datetime(day)})
    return document
