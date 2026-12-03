"""Ingest orchestration: fetch a day from SONGDEE, upsert into MongoDB.

Upserts are keyed on ``(date_key, vehicle_no)`` so re-running a day is safe —
it refreshes the existing rows instead of appending duplicates.
"""

import logging
import time
from dataclasses import asdict, dataclass, field
from datetime import date

from pymongo import UpdateOne
from pymongo.collection import Collection

from app.config import settings
from app.mongodb import (
    distance_cartrack_collection,
    distance_collection,
    distance_terminus_collection,
    do_besttech_collection,
    drivinglog_besttech_collection,
    drivinglog_dtc_collection,
    drivinglog_hino_collection,
    drivinglog_nostra_collection,
    drivinglog_thaitracking_collection,
    ensure_indexes,
    etl_log_collection,
    violation_collection,
)
from app.services.besttech import (
    BesttechClient,
    BesttechError,
    map_concrete_do,
    map_vehicle_daily,
    pick_vehicle_daily,
)
from app.services.cartrack import CartrackClient, map_distance as map_cartrack_distance
from app.services.dtc import DtcClient, map_summary_trip as map_dtc_log
from app.services.hino import HinoClient, HinoError, map_driving_log
from app.services.nostra import NostraClient, map_daily_distance as map_nostra_distance
from app.services.songdee import SongdeeClient, map_distance, map_violation
from app.services.terminus import (
    TerminusClient,
    TerminusNoDataError,
    default_day as terminus_default_day,
    map_distance as map_terminus_distance,
)
from app.services.thaitracking import ThaiTrackingClient, map_drivinglog as map_thaitracking_log
from app.services.vehicle_master import VehicleMasterLookup
from app.utils.dates import date_key, month_key, now_utc, parse_date, today_local

log = logging.getLogger(__name__)


def _fetched_counts(result: dict | None) -> list[int]:
    """ดึงค่า ``fetched`` ทุกตัวที่ซ้อนอยู่ใน result (บาง source เขียนหลาย collection ต่อวัน)"""
    counts: list[int] = []

    def walk(node) -> None:
        if isinstance(node, dict):
            if isinstance(node.get("fetched"), int):
                counts.append(node["fetched"])
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(result)
    return counts


def _collection_names(result: dict | None) -> list[str]:
    """ชื่อ collection ทุกตัวที่รอบนั้นเขียนลงไปจริง (เรียงแล้ว, ไม่ซ้ำ)

    จำเป็นเพราะชื่อ collection มาจาก env (``COLLECTION_*``) ไม่ได้ fix ในโค้ด — ถ้า CI กับ
    เครื่อง dev ตั้งไม่ตรงกัน ข้อมูลจะไปกองคนละที่โดยไม่มีใครรู้ (เคย hit มาแล้วตอน CI เขียนลง
    ``drivinglog_*`` ขณะที่รายงานอ่าน ``distance_*``) เก็บไว้ตรงนี้เพื่อให้ไล่ย้อนได้
    """
    names: set[str] = set()

    def walk(node) -> None:
        if isinstance(node, dict):
            if isinstance(node.get("collection"), str):
                names.add(node["collection"])
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(result)
    return sorted(names)


def _log_etl_run(
    source: str,
    day: date,
    status: str,
    started_at,
    result: dict | None = None,
    error: Exception | None = None,
    stage: str = "ingest",
) -> None:
    """บันทึกผลการ ingest 1 วันของ 1 source ลง ``etl_log`` — append-only (insert ทุกครั้ง
    ไม่ upsert) เพื่อให้เห็นประวัติการรันทุกรอบ รวมถึงรอบที่ error ก่อนจะสำเร็จในภายหลัง

    ``stage`` บอกว่าพังตรงไหน: ``"ingest"`` = เข้ามาถึงขั้นดึง/เขียนข้อมูลแล้ว, ``"job"`` =
    พังตั้งแต่ก่อนเริ่ม (env/secret ไม่ครบ, auth ไม่ผ่าน, สร้าง client ไม่สำเร็จ) ซึ่งเดิมไม่เคย
    มีร่องรอยใน etl_log เลย

    ``is_empty`` = รันผ่านแต่ดึงมาได้ 0 แถว — เคสเงียบที่อันตรายที่สุดเพราะ status ยังเป็น
    success (TERMINUS เป็นแบบนี้ติดกัน 18 วันโดยไม่มีใครรู้) แยกฟิลด์ไว้ต่างหากแทนการเปลี่ยน
    ค่า status เพื่อไม่ให้รายงานเดิมที่ filter ด้วย status พัง

    ``result`` รับเข้ามาเพื่อสรุปเป็น ``is_empty`` กับ ``collections`` เท่านั้น — ตัวก้อนเต็ม
    ไม่เก็บลง document เพราะใหญ่และทำให้ etl_log บวมโดยไม่ได้ใช้ (รายละเอียดรายคันอยู่ใน
    collection ข้อมูลจริงอยู่แล้ว)

    ``collections`` = ชื่อ collection ที่รอบนั้นเขียนลงไปจริง (list เพราะบาง source เขียน
    มากกว่า 1 ที่ต่อวัน เช่น songdee เขียน violation + distance, besttech เขียน drivinglog + do)

    การเขียน log เองต้องไม่ทำให้ ingest ที่ทำสำเร็จ/ล้มเหลวอยู่แล้วพังซ้ำ — ถ้า insert ไม่ผ่าน
    (เช่น Mongo สะดุดชั่วคราว) แค่ log ข้อผิดพลาดไว้ ไม่ raise ทับของเดิม
    """
    finished_at = now_utc()
    counts = _fetched_counts(result)
    document = {
        "source": source,
        "date_key": date_key(day),
        "etl_months": month_key(day),
        "status": status,
        "stage": stage,
        # รอบที่ error ยังไม่ทันได้ผลลัพธ์ -> list ว่าง
        "collections": _collection_names(result),
        # None = ไม่รู้ (รอบที่ error ยังไม่ทันได้ผลลัพธ์)
        "is_empty": (not any(counts)) if counts else None,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": round((finished_at - started_at).total_seconds(), 3),
        "error_type": type(error).__name__ if error else None,
        "error_message": str(error) if error else None,
    }
    try:
        etl_log_collection().insert_one(document)
    except Exception:
        log.exception("Failed to write etl_log for source=%s date=%s", source, date_key(day))


def log_job_failure(
    source: str,
    day: str | date | None,
    error: Exception,
    started_at=None,
) -> None:
    """บันทึก fail ที่เกิด *ก่อน* จะเข้า ``ingest_*_day`` ลง etl_log (stage = ``"job"``).

    ใช้จาก ``jobs/daily_*.py`` เพื่ออุดจุดบอดเดิม: ถ้า secret หาย / auth ไม่ผ่าน / สร้าง client
    ไม่สำเร็จ จะไม่มีแถวใน etl_log เลยสักแถว ทำให้แยกไม่ออกว่า "วันนั้นไม่มีข้อมูล" เพราะต้นทาง
    ไม่มีของ หรือเพราะงานไม่ได้รัน (เคส CARTRACK ที่เงียบไป 14 วัน)

    ตัวมันเองต้องไม่ raise ทับ error เดิมที่ job กำลังจะรายงาน — ``_log_etl_run`` กลืน
    ข้อผิดพลาดตอน insert ให้อยู่แล้ว ส่วน ``parse_date`` ที่อาจพังเองก็ครอบ try ไว้
    """
    try:
        target = parse_date(day)
    except Exception:
        target = parse_date(None)
    _log_etl_run(source, target, "error", started_at or now_utc(), error=error, stage="job")


@dataclass
class CollectionResult:
    collection: str
    fetched: int = 0
    written: int = 0
    inserted: int = 0
    updated: int = 0
    skipped: int = 0
    unrecognized_plates: list[str] = field(default_factory=list)


@dataclass
class IngestResult:
    date: str
    violation: CollectionResult
    distance: CollectionResult
    # จำนวนรถใน master_data.vehicle_master ที่โหลดมาใช้จับคู่
    vehicles_in_master: int = 0
    # ทะเบียนที่มีข้อมูล GPS แต่ยังไม่มีใน vehicle_master — branch/brand/fleet/plant จะเป็น null
    # ใช้เป็นรายการให้ทีมข้อมูลตามเพิ่มใน master
    plates_without_master: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


def _upsert(collection: Collection, documents: list[dict]) -> CollectionResult:
    result = CollectionResult(collection=collection.name)
    result.fetched = len(documents)

    operations: list[UpdateOne] = []
    seen: set[tuple[str, str]] = set()
    stamp = now_utc()

    for document in documents:
        key = (document["date_key"], document.get("vehicle_no"))
        if not key[1]:
            result.skipped += 1
            continue
        if key in seen:
            # Same plate twice in one payload — last row wins, count once.
            result.skipped += 1
        seen.add(key)

        # plate_normalized เป็นธงชั่วคราว ไม่เก็บลง DB — ใช้แค่รายงานทะเบียนที่แปลงไม่ได้
        if not document.pop("plate_normalized", True):
            result.unrecognized_plates.append(str(document.get("vehicle_no")))

        # updated_at = เวลาที่เขียนทับล่าสุด (เปลี่ยนทุกครั้งที่รันซ้ำ)
        document["updated_at"] = stamp
        operations.append(
            UpdateOne(
                {"date_key": key[0], "vehicle_no": key[1]},
                # ใช้ $replaceWith แทน $set เพื่อ "เขียนทับทั้ง document"
                #   1. ลำดับฟิลด์ text → number → date เป็นไปตามที่ map_* กำหนดจริง
                #      ($set จะคงลำดับเดิมของ document เก่าไว้ ทำให้จัดลำดับใหม่ไม่ได้)
                #   2. ฟิลด์เก่าที่เลิกใช้แล้วหายไปเองโดยไม่ต้อง $unset
                # ingested_at = เวลาที่บันทึกครั้งแรก — $ifNull คงค่าเดิมไว้เมื่อเป็นการอัปเดต
                [
                    {
                        "$replaceWith": {
                            "$mergeObjects": [
                                {"$literal": document},
                                {"ingested_at": {"$ifNull": ["$ingested_at", stamp]}},
                            ]
                        }
                    }
                ],
                upsert=True,
            )
        )

    if not operations:
        return result

    written = collection.bulk_write(operations, ordered=False)
    result.inserted = written.upserted_count
    result.updated = written.modified_count
    result.written = written.upserted_count + written.modified_count
    return result


def _upsert_do(collection: Collection, documents: list[dict]) -> CollectionResult:
    """เหมือน ``_upsert`` แต่ key ด้วย ``do_no`` แทน (date_key, vehicle_no) — ใบส่งคอนกรีตแต่ละใบ
    (concrete_do) มีได้หลายใบต่อคันต่อวัน จึงต้อง key ด้วยเลขที่ใบซึ่ง unique อยู่แล้วที่ต้นทาง
    """
    result = CollectionResult(collection=collection.name)
    result.fetched = len(documents)

    operations: list[UpdateOne] = []
    seen: set[str] = set()
    stamp = now_utc()

    for document in documents:
        do_no = document.get("do_no")
        if not do_no:
            result.skipped += 1
            continue
        if do_no in seen:
            # Same do_no twice in one payload — last row wins, count once.
            result.skipped += 1
        seen.add(do_no)

        # plate_normalized เป็นธงชั่วคราว ไม่เก็บลง DB — ใช้แค่รายงานทะเบียนที่แปลงไม่ได้
        if not document.pop("plate_normalized", True):
            result.unrecognized_plates.append(str(document.get("vehicle_no")))

        document["updated_at"] = stamp
        operations.append(
            UpdateOne(
                {"do_no": do_no},
                [
                    {
                        "$replaceWith": {
                            "$mergeObjects": [
                                {"$literal": document},
                                {"ingested_at": {"$ifNull": ["$ingested_at", stamp]}},
                            ]
                        }
                    }
                ],
                upsert=True,
            )
        )

    if not operations:
        return result

    written = collection.bulk_write(operations, ordered=False)
    result.inserted = written.upserted_count
    result.updated = written.modified_count
    result.written = written.upserted_count + written.modified_count
    return result


def ingest_day(
    day: str | date | None = None,
    client: SongdeeClient | None = None,
    master: VehicleMasterLookup | None = None,
) -> IngestResult:
    """Fetch and store one calendar day. ``None`` means yesterday (Asia/Bangkok)."""
    target = parse_date(day)
    started_at = now_utc()
    api = client or SongdeeClient()
    # โหลด vehicle_master ครั้งเดียวแล้วใช้ซ้ำ (backfill หลายวันจะส่งตัวเดิมเข้ามา)
    lookup = master or VehicleMasterLookup()

    ensure_indexes()
    log.info("Ingesting SONGDEE GPS for %s", date_key(target))

    try:
        violations = [map_violation(row, target, lookup) for row in api.get_violations(target)]
        distances = [map_distance(row, target, lookup) for row in api.get_distances(target)]

        result = IngestResult(
            date=date_key(target),
            violation=_upsert(violation_collection(), violations),
            distance=_upsert(distance_collection(), distances),
            vehicles_in_master=len(lookup),
            plates_without_master=sorted(lookup.unmatched_plates),
        )
    except Exception as exc:
        _log_etl_run("songdee", target, "error", started_at, error=exc)
        raise
    _log_etl_run("songdee", target, "success", started_at, result=result.as_dict())

    log.info(
        "Done %s — violation %s/%s, distance %s/%s, ไม่มีใน master %s คัน",
        result.date,
        result.violation.written,
        result.violation.fetched,
        result.distance.written,
        result.distance.fetched,
        len(result.plates_without_master),
    )
    return result


@dataclass
class HinoIngestResult:
    date: str
    drivinglog: CollectionResult
    # จำนวนรถใน master_data.vehicle_master ที่โหลดมาใช้จับคู่
    vehicles_in_master: int = 0
    # ทะเบียนที่มีข้อมูล GPS แต่ยังไม่มีใน vehicle_master — branch/brand/fleet/plant จะเป็น null
    plates_without_master: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


def ingest_hino_day(
    day: str | date | None = None,
    client: HinoClient | None = None,
    master: VehicleMasterLookup | None = None,
) -> HinoIngestResult:
    """Fetch and store one calendar day of HINO CONNECT driving summaries.

    ``None`` means yesterday (Asia/Bangkok). ดึง vid_list จาก ``ListMember`` ทุกครั้ง
    (ไม่ cache ข้ามวัน) เผื่อมีรถเพิ่ม/ลดระหว่างรอบ backfill หลายวัน
    """
    target = parse_date(day)
    started_at = now_utc()
    api = client or HinoClient()
    # โหลด vehicle_master ครั้งเดียวแล้วใช้ซ้ำ (backfill หลายวันจะส่งตัวเดิมเข้ามา)
    lookup = master or VehicleMasterLookup()

    ensure_indexes()
    log.info("Ingesting HINO CONNECT driving log for %s", date_key(target))

    try:
        vehicles = api.list_vehicles()
        vid_list = [v["id"] for v in vehicles if v.get("id") is not None]
        rows = api.get_driving_report(target, vid_list) if vid_list else []
        documents = [map_driving_log(row, target, lookup) for row in rows]
        # ตั้งแต่ 2026-10-09 ต้นทางตอบ 200 แต่ทุกฟิลด์เป็น 0 ทุกคัน (ก่อนหน้านั้นไม่เคยมีวันไหน
        # ที่ทั้ง fleet เป็น 0 เลย) — เขียนลงไปจะดูเหมือนรถจอดทั้งเดือน จึงให้ล้มเสียงดัง
        # ไปอยู่ใน etl_log แทน แล้วค่อยกดดึงใหม่เมื่อต้นทางกลับมาปกติ
        if len(documents) >= 5 and not any(d.get("distance_km") for d in documents):
            raise HinoError(
                f"ต้นทางคืนระยะทาง 0 ทุกคัน ({len(documents)} คัน) ของวันที่ "
                f"{date_key(target)} — น่าจะเป็นปัญหาฝั่ง HINO CONNECT จึงไม่บันทึก"
            )

        result = HinoIngestResult(
            date=date_key(target),
            drivinglog=_upsert(drivinglog_hino_collection(), documents),
            vehicles_in_master=len(lookup),
            plates_without_master=sorted(lookup.unmatched_plates),
        )
    except Exception as exc:
        _log_etl_run("hino", target, "error", started_at, error=exc)
        raise
    _log_etl_run("hino", target, "success", started_at, result=result.as_dict())

    log.info(
        "Done %s — drivinglog_hino %s/%s, ไม่มีใน master %s คัน",
        result.date,
        result.drivinglog.written,
        result.drivinglog.fetched,
        len(result.plates_without_master),
    )
    return result


def ingest_hino_range(start: str | date, end: str | date) -> list[HinoIngestResult]:
    """Backfill an inclusive date range using a single API session."""
    from datetime import timedelta

    first, last = parse_date(start), parse_date(end)
    if first > last:
        first, last = last, first

    api = HinoClient()
    lookup = VehicleMasterLookup()
    results = []
    current = first
    while current <= last:
        results.append(ingest_hino_day(current, client=api, master=lookup))
        current += timedelta(days=1)
    return results


def ingest_range(start: str | date, end: str | date) -> list[IngestResult]:
    """Backfill an inclusive date range using a single API session."""
    from datetime import timedelta

    first, last = parse_date(start), parse_date(end)
    if first > last:
        first, last = last, first

    api = SongdeeClient()
    lookup = VehicleMasterLookup()
    results = []
    current = first
    while current <= last:
        results.append(ingest_day(current, client=api, master=lookup))
        current += timedelta(days=1)
    return results


@dataclass
class ThaiTrackingIngestResult:
    date: str
    drivinglog: CollectionResult
    # จำนวนรถใน master_data.vehicle_master ที่โหลดมาใช้จับคู่
    vehicles_in_master: int = 0
    # ทะเบียนที่มีข้อมูล GPS แต่ยังไม่มีใน vehicle_master — branch/brand/fleet/plant จะเป็น null
    plates_without_master: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


def ingest_thaitracking_day(
    day: str | date | None = None,
    client: ThaiTrackingClient | None = None,
    master: VehicleMasterLookup | None = None,
) -> ThaiTrackingIngestResult:
    """Fetch and store one calendar day of THAI TRACKING daily activity summaries.

    ``None`` means yesterday (Asia/Bangkok). ``client=None`` opens (and closes)
    its own headless-browser session for just this one day — pass an already
    logged-in client (see ``ingest_thaitracking_range``) to reuse a session
    across several days instead.
    """
    target = parse_date(day)
    started_at = now_utc()
    lookup = master or VehicleMasterLookup()

    ensure_indexes()
    log.info("Ingesting THAI TRACKING driving log for %s", date_key(target))

    try:
        if client is not None:
            rows = client.get_daily_report(target)
        else:
            with ThaiTrackingClient() as api:
                rows = api.get_daily_report(target)

        documents = [map_thaitracking_log(row, target, lookup) for row in rows]

        result = ThaiTrackingIngestResult(
            date=date_key(target),
            drivinglog=_upsert(drivinglog_thaitracking_collection(), documents),
            vehicles_in_master=len(lookup),
            plates_without_master=sorted(lookup.unmatched_plates),
        )
    except Exception as exc:
        _log_etl_run("thaitracking", target, "error", started_at, error=exc)
        raise
    _log_etl_run("thaitracking", target, "success", started_at, result=result.as_dict())

    log.info(
        "Done %s — drivinglog_thaitracking %s/%s, ไม่มีใน master %s คัน",
        result.date,
        result.drivinglog.written,
        result.drivinglog.fetched,
        len(result.plates_without_master),
    )
    return result


def ingest_thaitracking_range(start: str | date, end: str | date) -> list[ThaiTrackingIngestResult]:
    """Backfill an inclusive date range using a single logged-in browser session.

    Long backfills (months of days) are best-effort per day: a single day that
    times out or errors is logged and skipped rather than aborting every
    remaining day — days already upserted before the failure stay in Mongo.
    """
    from datetime import timedelta

    first, last = parse_date(start), parse_date(end)
    if first > last:
        first, last = last, first

    lookup = VehicleMasterLookup()
    results = []
    failed_dates: list[str] = []
    with ThaiTrackingClient() as api:
        current = first
        while current <= last:
            try:
                results.append(ingest_thaitracking_day(current, client=api, master=lookup))
            except Exception:
                log.exception("THAI TRACKING backfill failed for %s — skipping", date_key(current))
                failed_dates.append(date_key(current))
            current += timedelta(days=1)

    if failed_dates:
        log.warning(
            "THAI TRACKING backfill: %s/%s day(s) failed: %s",
            len(failed_dates),
            (last - first).days + 1,
            ", ".join(failed_dates),
        )
    return results


@dataclass
class DtcIngestResult:
    date: str
    drivinglog: CollectionResult
    # จำนวนรถใน master_data.vehicle_master ที่โหลดมาใช้จับคู่
    vehicles_in_master: int = 0
    # ทะเบียนที่มีข้อมูล GPS แต่ยังไม่มีใน vehicle_master — branch/brand/fleet/plant จะเป็น null
    plates_without_master: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


def ingest_dtc_day(
    day: str | date | None = None,
    client: DtcClient | None = None,
    master: VehicleMasterLookup | None = None,
) -> DtcIngestResult:
    """Fetch and store one calendar day of DTC (gps.dtc.co.th) trip summaries.

    ``None`` means yesterday (Asia/Bangkok). ดึง ``getVehicleMaster`` ทุกครั้ง
    (ไม่ cache ข้ามวัน) เพื่อผูก ``license_plate`` เข้ากับ ``gps_id`` ให้ตรงปัจจุบันเสมอ
    เผื่อมีรถเพิ่ม/ลดระหว่างรอบ backfill หลายวัน — เหมือน vid_list ของ HinoClient.
    """
    target = parse_date(day)
    started_at = now_utc()
    api = client or DtcClient()
    # โหลด vehicle_master ครั้งเดียวแล้วใช้ซ้ำ (backfill หลายวันจะส่งตัวเดิมเข้ามา)
    lookup = master or VehicleMasterLookup()

    ensure_indexes()
    log.info("Ingesting DTC driving log for %s", date_key(target))

    try:
        plate_by_gps_id = api.get_plate_lookup()

        rows = api.get_daily_report(target)
        for row in rows:
            row["license_plate"] = plate_by_gps_id.get(row.get("gps_id"))
        documents = [map_dtc_log(row, target, lookup) for row in rows]

        result = DtcIngestResult(
            date=date_key(target),
            drivinglog=_upsert(drivinglog_dtc_collection(), documents),
            vehicles_in_master=len(lookup),
            plates_without_master=sorted(lookup.unmatched_plates),
        )
    except Exception as exc:
        _log_etl_run("dtc", target, "error", started_at, error=exc)
        raise
    _log_etl_run("dtc", target, "success", started_at, result=result.as_dict())

    log.info(
        "Done %s — drivinglog_dtc %s/%s, ไม่มีใน master %s คัน",
        result.date,
        result.drivinglog.written,
        result.drivinglog.fetched,
        len(result.plates_without_master),
    )
    return result


def ingest_dtc_range(
    start: str | date, end: str | date, chunk_days: int = 30
) -> list[DtcIngestResult]:
    """Backfill an inclusive date range with as few DTC API calls as possible.

    Unlike ``ingest_hino_range``/``ingest_thaitracking_range`` this deliberately
    does NOT loop one ``getSummaryTripReport`` call per day: DTC's own SRS caps
    requests at 3/minute/IP (HTTP 429) and threatens an account-level lock past
    an undocumented quota (HTTP 423). Since the endpoint already accepts an
    arbitrary date range and returns one row per day per vehicle
    (``DtcClient.get_range_report``), a year-long backfill only needs a
    handful of chunked calls — sleeping between chunks to stay well under the
    documented limit — with all per-day upserts done locally against MongoDB
    (not rate-limited) afterwards.
    """
    from datetime import timedelta

    first, last = parse_date(start), parse_date(end)
    if first > last:
        first, last = last, first

    api = DtcClient()
    lookup = VehicleMasterLookup()
    ensure_indexes()

    by_day: dict[str, list[dict]] = {}
    try:
        plate_by_gps_id = api.get_plate_lookup()

        chunk_start = first
        while chunk_start <= last:
            chunk_end = min(chunk_start + timedelta(days=chunk_days - 1), last)
            log.info("Fetching DTC driving log %s..%s", date_key(chunk_start), date_key(chunk_end))
            for row in api.get_range_report(chunk_start, chunk_end):
                report_date = row.get("report_date")
                if not report_date:
                    continue
                row["license_plate"] = plate_by_gps_id.get(row.get("gps_id"))
                by_day.setdefault(report_date, []).append(row)

            chunk_start = chunk_end + timedelta(days=1)
            if chunk_start <= last:
                time.sleep(20)  # stay well under DTC's documented 3 requests/minute cap
    except Exception as exc:
        # ไม่รู้ว่าวันไหนใน range จะมี/ไม่มีข้อมูลจริง เพราะ fetch ยังไม่เสร็จ —
        # log ว่า error ไว้ทุกวันที่ขอมา เพื่อให้เห็นใน etl_log ว่า backfill ช่วงนี้ล้มเหลวทั้งก้อน
        fetch_failed_at = now_utc()
        day_iter = first
        while day_iter <= last:
            _log_etl_run("dtc", day_iter, "error", fetch_failed_at, error=exc)
            day_iter += timedelta(days=1)
        raise

    results = []
    current = first
    while current <= last:
        key = date_key(current)
        day_started_at = now_utc()
        documents = [map_dtc_log(row, current, lookup) for row in by_day.get(key, [])]
        result = DtcIngestResult(
            date=key,
            drivinglog=_upsert(drivinglog_dtc_collection(), documents),
            vehicles_in_master=len(lookup),
            plates_without_master=sorted(lookup.unmatched_plates),
        )
        _log_etl_run("dtc", current, "success", day_started_at, result=result.as_dict())
        results.append(result)
        current += timedelta(days=1)

    log.info(
        "Done DTC backfill %s..%s — %s day(s), %s row(s) fetched total",
        date_key(first),
        date_key(last),
        len(results),
        sum(len(v) for v in by_day.values()),
    )
    return results


@dataclass
class BesttechIngestResult:
    date: str
    drivinglog: CollectionResult
    do: CollectionResult
    # จำนวนรถใน master_data.vehicle_master ที่โหลดมาใช้จับคู่
    vehicles_in_master: int = 0
    # ทะเบียนที่มีข้อมูล GPS แต่ยังไม่มีใน vehicle_master — branch/brand/fleet/plant จะเป็น null
    plates_without_master: list[str] = field(default_factory=list)
    # concrete_do ล้ม (ต้นทางช้า/ล็อก) — ระยะทางยังเขียนได้ตามปกติ แต่ DO ของวันนี้ยังขาด
    do_error: str | None = None

    def as_dict(self) -> dict:
        return asdict(self)


# เพดานช่วงวันที่ของ BESTTECH ทั้งสอง endpoint — ขอเกิน 7 วันจะได้ error.DateTime_RangeExceed_7
BESTTECH_MAX_RANGE_DAYS = 7


def _store_besttech_day(
    day: date,
    vehicle_rows: list[dict],
    do_rows: list[dict],
    lookup: VehicleMasterLookup,
    started_at,
    do_error: str | None = None,
) -> BesttechIngestResult:
    """แปลง raw rows ของ 1 วัน -> เขียนลง 2 collection + บันทึก etl_log.

    ใช้ร่วมกันระหว่างการดึงรายวัน (``ingest_besttech_day``) กับการ backfill แบบดึงเป็นช่วง
    (``ingest_besttech_range``) เพื่อให้ logic การ dedupe/เขียนเป็นชุดเดียวกัน
    """
    try:
        picked_rows, plate_by_code = pick_vehicle_daily(vehicle_rows)
        drivinglog_documents = [map_vehicle_daily(row, day, lookup) for row in picked_rows]

        for row in do_rows:
            row["_plate_raw"] = plate_by_code.get(row.get("vehicle_no"))
        do_documents = [map_concrete_do(row, day, lookup) for row in do_rows]

        result = BesttechIngestResult(
            date=date_key(day),
            drivinglog=_upsert(drivinglog_besttech_collection(), drivinglog_documents),
            do=_upsert_do(do_besttech_collection(), do_documents),
            vehicles_in_master=len(lookup),
            plates_without_master=sorted(lookup.unmatched_plates),
            do_error=do_error,
        )
    except Exception as exc:
        _log_etl_run("besttech", day, "error", started_at, error=exc)
        raise
    _log_etl_run("besttech", day, "success", started_at, result=result.as_dict())

    log.info(
        "Done %s — drivinglog_besttech %s/%s (จาก %s แถวดิบ), do_besttech %s/%s, ไม่มีใน master %s คัน",
        result.date,
        result.drivinglog.written,
        result.drivinglog.fetched,
        len(vehicle_rows),
        result.do.written,
        result.do.fetched,
        len(result.plates_without_master),
    )
    return result


def ingest_besttech_day(
    day: str | date | None = None,
    client: BesttechClient | None = None,
    master: VehicleMasterLookup | None = None,
) -> BesttechIngestResult:
    """Fetch and store one calendar day of BESTTECH concrete-truck GPS (2 collections).

    ``None`` means yesterday (Asia/Bangkok). ดึง ``concrete_vehicle_daily`` ก่อนเสมอ เพื่อสร้าง
    แผนที่ "โค้ดรถ -> ทะเบียนดิบ" ไว้ผูกให้ ``concrete_do`` ต่อ (endpoint นั้นมีแต่โค้ดรถเปล่าๆ
    ไม่มีทะเบียนติดมาด้วย — ดู app/services/besttech.py)
    """
    target = parse_date(day)
    started_at = now_utc()
    api = client or BesttechClient()
    # โหลด vehicle_master ครั้งเดียวแล้วใช้ซ้ำ (backfill หลายวันจะส่งตัวเดิมเข้ามา)
    lookup = master or VehicleMasterLookup()

    ensure_indexes()
    log.info("Ingesting BESTTECH concrete GPS for %s", date_key(target))

    try:
        vehicle_rows = _fetch_besttech_vehicle_daily(api, target)
    except Exception as exc:
        _log_etl_run("besttech", target, "error", started_at, error=exc)
        raise
    if not vehicle_rows:
        exc = BesttechError(f"/history ไม่มีจุด GPS ของรถคันไหนเลยในวันที่ {date_key(target)}")
        _log_etl_run("besttech", target, "error", started_at, error=exc)
        raise exc
    do_rows, do_error = _fetch_besttech_do(api, target, target)
    return _store_besttech_day(target, vehicle_rows, do_rows, lookup, started_at, do_error)


def _fetch_besttech_vehicle_daily(api: BesttechClient, day: date) -> list[dict]:
    """ระยะทางรายวัน: concrete_vehicle_daily ก่อน (ครั้งเดียวได้ทุกคัน ~6 นาที, timeout ยาว) —
    ถ้าล้มหรือว่าง ค่อยคำนวณจากเลขไมล์ของ /history ทีละคัน (~25 นาที แต่คนละ endpoint จึงไม่
    ติดล็อกของ concrete_vehicle_daily)."""
    try:
        rows = api.get_vehicle_daily_raw(day, day)
        if rows:
            return rows
        log.warning("BESTTECH concrete_vehicle_daily %s ว่าง — ใช้ /history แทน", day)
    except Exception as exc:  # noqa: BLE001
        log.warning("BESTTECH concrete_vehicle_daily %s ล้ม (%s) — ใช้ /history แทน", day, exc)
    return api.get_vehicle_daily_from_history(day)


def _fetch_besttech_do(api: BesttechClient, first: date, last: date) -> tuple[list[dict], str | None]:
    """concrete_do ยิงหลังสุดเสมอและไม่ทำให้ทั้ง job ล้ม — endpoint นี้ช้า (หลายนาที) และถ้าค้าง
    จะล็อก key ทั้งหมด ระยะทางที่ได้จาก /history แล้วจึงต้องไม่หายไปเพราะ DO."""
    if not settings.BESTTECH_FETCH_DO:
        return [], "skipped (BESTTECH_FETCH_DO=0)"
    try:
        return api.get_do_raw(first, last), None
    except Exception as exc:  # noqa: BLE001 — บันทึกลง result แทนการล้มทั้ง job
        log.warning("BESTTECH concrete_do %s..%s ล้ม (ระยะทางยังเขียนตามปกติ): %s", first, last, exc)
        return [], f"{type(exc).__name__}: {exc}"


def _group_by_day(rows: list[dict], field_name: str) -> dict[str, list[dict]]:
    """จัดกลุ่ม raw rows ตามวัน (``date`` ของ concrete_vehicle_daily / ``doc_date`` ของ concrete_do)."""
    grouped: dict[str, list[dict]] = {}
    undated = 0
    for row in rows:
        key = str(row.get(field_name) or "").strip()[:10]
        if not key:
            undated += 1
            continue
        grouped.setdefault(key, []).append(row)
    if undated:
        log.warning("BESTTECH: %s แถวไม่มีฟิลด์ %s — ข้ามไป", undated, field_name)
    return grouped


def ingest_besttech_range(
    start: str | date, end: str | date, chunk_days: int = BESTTECH_MAX_RANGE_DAYS
) -> list[BesttechIngestResult]:
    """Backfill an inclusive date range.

    ทั้งสอง endpoint รับช่วงวันที่ได้ และทุกแถวมีวันติดมาด้วย (``date`` / ``doc_date``) จึงดึงทีละ
    ก้อนละไม่เกิน 7 วัน (เพดานของต้นทาง — เกินกว่านั้นได้ ``error.DateTime_RangeExceed_7`` กลับมา)
    แล้วค่อยแยกเป็นรายวันตอนเขียน — ลด request ลง 7 เท่าเทียบกับการยิงวันละ 2 ครั้ง ซึ่งสำคัญมาก
    เพราะต้นทาง rate-limit ไว (``error.TooManyRequests``)
    """
    from datetime import timedelta

    first, last = parse_date(start), parse_date(end)
    if first > last:
        first, last = last, first

    chunk_days = max(1, min(chunk_days, BESTTECH_MAX_RANGE_DAYS))

    api = BesttechClient()
    lookup = VehicleMasterLookup()
    ensure_indexes()

    results: list[BesttechIngestResult] = []
    chunk_start = first
    while chunk_start <= last:
        chunk_end = min(chunk_start + timedelta(days=chunk_days - 1), last)
        log.info("Ingesting BESTTECH concrete GPS for %s..%s", chunk_start, chunk_end)

        # ระยะทาง: ทีละวัน (ดู _fetch_besttech_vehicle_daily) — DO: concrete_do ทีละก้อน 7 วัน (ช้า ยิงหลังสุด)
        vehicle_by_day = {
            date_key(chunk_start + timedelta(days=i)): _fetch_besttech_vehicle_daily(
                api, chunk_start + timedelta(days=i)
            )
            for i in range((chunk_end - chunk_start).days + 1)
        }
        do_rows, do_error = _fetch_besttech_do(api, chunk_start, chunk_end)
        do_by_day = _group_by_day(do_rows, "doc_date")

        current = chunk_start
        while current <= chunk_end:
            key = date_key(current)
            results.append(
                _store_besttech_day(
                    current,
                    vehicle_by_day.get(key, []),
                    do_by_day.get(key, []),
                    lookup,
                    now_utc(),
                    do_error,
                )
            )
            current += timedelta(days=1)
        chunk_start = chunk_end + timedelta(days=1)
        if chunk_start <= last:
            # เว้นจังหวะก่อนก้อนถัดไป — ต้นทางตอบ error.TooManyRequests ถ้ายิงติดกันเร็วเกินไป
            time.sleep(5)
    return results


@dataclass
class NostraIngestResult:
    date: str
    drivinglog: CollectionResult
    # จำนวนรถใน master_data.vehicle_master ที่โหลดมาใช้จับคู่
    vehicles_in_master: int = 0
    # ทะเบียนที่มีข้อมูล GPS แต่ยังไม่มีใน vehicle_master — branch/brand/fleet/plant จะเป็น null
    plates_without_master: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


def ingest_nostra_day(
    day: str | date | None = None,
    client: NostraClient | None = None,
    master: VehicleMasterLookup | None = None,
) -> NostraIngestResult:
    """Fetch and store one calendar day of NOSTRA daily distance (mileage-diff).

    ``None`` means yesterday (Asia/Bangkok). ต้องมี snapshot ของทั้งวัน ``day`` และวันถัดไป
    (``day + 1``) อยู่แล้วใน ``nostra.currentLocation`` ถึงจะคำนวณระยะทางได้ — ดู
    app/services/nostra.py ว่าทำไม
    """
    target = parse_date(day)
    started_at = now_utc()
    api = client or NostraClient()
    # โหลด vehicle_master ครั้งเดียวแล้วใช้ซ้ำ (backfill หลายวันจะส่งตัวเดิมเข้ามา)
    lookup = master or VehicleMasterLookup()

    ensure_indexes()
    log.info("Ingesting NOSTRA daily distance for %s", date_key(target))

    try:
        rows = api.get_daily_distance(target)
        documents = [map_nostra_distance(row, target, lookup) for row in rows]

        result = NostraIngestResult(
            date=date_key(target),
            drivinglog=_upsert(drivinglog_nostra_collection(), documents),
            vehicles_in_master=len(lookup),
            plates_without_master=sorted(lookup.unmatched_plates),
        )
    except Exception as exc:
        _log_etl_run("nostra", target, "error", started_at, error=exc)
        raise
    _log_etl_run("nostra", target, "success", started_at, result=result.as_dict())

    log.info(
        "Done %s — drivinglog_nostra %s/%s, ไม่มีใน master %s คัน",
        result.date,
        result.drivinglog.written,
        result.drivinglog.fetched,
        len(result.plates_without_master),
    )
    return result


def ingest_nostra_range(start: str | date, end: str | date) -> list[NostraIngestResult]:
    """Backfill an inclusive date range."""
    from datetime import timedelta

    first, last = parse_date(start), parse_date(end)
    if first > last:
        first, last = last, first

    api = NostraClient()
    lookup = VehicleMasterLookup()
    results = []
    current = first
    while current <= last:
        results.append(ingest_nostra_day(current, client=api, master=lookup))
        current += timedelta(days=1)
    return results


@dataclass
class TerminusIngestResult:
    date: str
    distance: CollectionResult
    # จำนวนรถใน master_data.vehicle_master ที่โหลดมาใช้จับคู่
    vehicles_in_master: int = 0
    # ทะเบียนที่มีข้อมูล GPS แต่ยังไม่มีใน vehicle_master — branch/brand/fleet/plant จะเป็น null
    plates_without_master: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


def ingest_terminus_day(
    day: str | date | None = None,
    client: TerminusClient | None = None,
    master: VehicleMasterLookup | None = None,
) -> TerminusIngestResult:
    """Fetch and store one calendar day of TERMINUS driving-distance rows.

    ``None`` = วันนี้ลบ ``terminus.LAG_DAYS`` (Asia/Bangkok) — ต้นทางปล่อยข้อมูลวัน D ตอนเช้าวัน
    D+2 ถ้าได้ 0 แถวจะ raise ``TerminusNoDataError`` (etl_log = error) แทนที่จะบันทึกเป็น
    success ว่างๆ เหมือนเดิม ดึงรายชื่อทะเบียนทั้งหมดก่อนเสมอ (ไม่ cache
    ข้ามวัน เผื่อมีรถเพิ่ม/ลดระหว่างรอบ backfill หลายวัน — เหมือน vid_list ของ HinoClient/
    plate_by_gps_id ของ DtcClient) แล้วค่อยส่งไปกรองข้อมูลของวันนั้น ``gps_vendor`` ที่ไม่ใช่
    "terminus" ถูกกรองทิ้งไปแล้วตั้งแต่ใน ``TerminusClient.get_daily_distance``
    """
    target = parse_date(day) if day is not None else terminus_default_day(today_local())
    started_at = now_utc()
    api = client or TerminusClient()
    # โหลด vehicle_master ครั้งเดียวแล้วใช้ซ้ำ (backfill หลายวันจะส่งตัวเดิมเข้ามา)
    lookup = master or VehicleMasterLookup()

    ensure_indexes()
    log.info("Ingesting TERMINUS driving distance for %s", date_key(target))

    try:
        plates = api.get_plate_numbers()
        if not plates:
            raise TerminusNoDataError("/drivingdistance/platenumber คืนรายชื่อทะเบียนว่าง")
        rows = api.get_daily_distance(target, plates)
        if not rows:
            raise TerminusNoDataError(
                f"ต้นทางยังไม่มีแถว terminus ของวันที่ {date_key(target)} "
                "(ปกติปล่อยราว 06:20 น. ของวัน D+2)"
            )
        documents = [map_terminus_distance(row, target, lookup) for row in rows]

        result = TerminusIngestResult(
            date=date_key(target),
            distance=_upsert(distance_terminus_collection(), documents),
            vehicles_in_master=len(lookup),
            plates_without_master=sorted(lookup.unmatched_plates),
        )
    except Exception as exc:
        _log_etl_run("terminus", target, "error", started_at, error=exc)
        raise
    _log_etl_run("terminus", target, "success", started_at, result=result.as_dict())

    log.info(
        "Done %s — distance_terminus %s/%s, ไม่มีใน master %s คัน",
        result.date,
        result.distance.written,
        result.distance.fetched,
        len(result.plates_without_master),
    )
    return result


def ingest_terminus_range(
    start: str | date, end: str | date, chunk_days: int = 60
) -> list[TerminusIngestResult]:
    """Backfill an inclusive date range with as few TERMINUS API calls as possible.

    เหมือน ``ingest_dtc_range`` — ยิงเป็นก้อนใหญ่ (``chunk_days`` วันต่อคำขอ ผ่าน
    ``TerminusClient.get_range_distance``) แล้วกลุ่มผลลัพธ์ตาม ``date`` ในเครื่องก่อน upsert
    ทีละวัน แทนที่จะวน ``ingest_terminus_day`` ทีละวัน (ยิง API 2 ครั้ง/วัน) ซึ่งช้ามากสำหรับ
    backfill ย้อนหลังหลายเดือน
    """
    from datetime import timedelta

    first, last = parse_date(start), parse_date(end)
    if first > last:
        first, last = last, first

    api = TerminusClient()
    lookup = VehicleMasterLookup()
    ensure_indexes()

    by_day: dict[str, list[dict]] = {}
    empty_days: list[str] = []
    try:
        plates = api.get_plate_numbers()

        chunk_start = first
        while chunk_start <= last:
            chunk_end = min(chunk_start + timedelta(days=chunk_days - 1), last)
            log.info(
                "Fetching TERMINUS distance %s..%s", date_key(chunk_start), date_key(chunk_end)
            )
            for row in api.get_range_distance(chunk_start, chunk_end, plates):
                row_date = row.get("date")
                if not row_date:
                    continue
                by_day.setdefault(row_date, []).append(row)
            chunk_start = chunk_end + timedelta(days=1)
    except Exception as exc:
        # ไม่รู้ว่าวันไหนใน range จะมี/ไม่มีข้อมูลจริง เพราะ fetch ยังไม่เสร็จ —
        # log ว่า error ไว้ทุกวันที่ขอมา เพื่อให้เห็นใน etl_log ว่า backfill ช่วงนี้ล้มเหลวทั้งก้อน
        fetch_failed_at = now_utc()
        day_iter = first
        while day_iter <= last:
            _log_etl_run("terminus", day_iter, "error", fetch_failed_at, error=exc)
            day_iter += timedelta(days=1)
        raise

    results = []
    current = first
    while current <= last:
        key = date_key(current)
        day_started_at = now_utc()
        day_rows = by_day.get(key, [])
        if not day_rows:
            # วันที่ไม่มีแถวเลยต้องเห็นเป็น error ใน etl_log — ไม่ใช่ success ว่างๆ ที่ไม่มีใครเห็น
            _log_etl_run(
                "terminus",
                current,
                "error",
                day_started_at,
                error=TerminusNoDataError(f"ต้นทางไม่มีแถว terminus ของวันที่ {key}"),
            )
            empty_days.append(key)
            current += timedelta(days=1)
            continue
        documents = [map_terminus_distance(row, current, lookup) for row in day_rows]
        result = TerminusIngestResult(
            date=key,
            distance=_upsert(distance_terminus_collection(), documents),
            vehicles_in_master=len(lookup),
            plates_without_master=sorted(lookup.unmatched_plates),
        )
        _log_etl_run("terminus", current, "success", day_started_at, result=result.as_dict())
        results.append(result)
        current += timedelta(days=1)

    log.info(
        "Done TERMINUS backfill %s..%s — %s day(s), %s row(s) fetched total",
        date_key(first),
        date_key(last),
        len(results),
        sum(len(v) for v in by_day.values()),
    )
    if empty_days:
        # เขียนวันที่มีข้อมูลไปแล้ว — raise ท้ายสุดเพื่อให้ job exit non-zero และ CI แจ้งเตือน
        raise TerminusNoDataError(f"ไม่มีแถว terminus {len(empty_days)} วัน: {', '.join(empty_days)}")
    return results


@dataclass
class CartrackIngestResult:
    date: str
    distance: CollectionResult
    # จำนวนรถใน master_data.vehicle_master ที่โหลดมาใช้จับคู่
    vehicles_in_master: int = 0
    # ทะเบียนที่มีข้อมูล GPS แต่ยังไม่มีใน vehicle_master — branch/brand/fleet/plant จะเป็น null
    plates_without_master: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


def ingest_cartrack_day(
    day: str | date | None = None,
    client: CartrackClient | None = None,
    master: VehicleMasterLookup | None = None,
    vehicles: list[dict] | None = None,
) -> CartrackIngestResult:
    """Fetch and store one calendar day of CARTRACK daily distance.

    ``None`` means yesterday (Asia/Bangkok). ระยะทางมาจาก ``/vehicles/{registration}/odometer``
    ซึ่งยิงได้ทีละคัน — ``vehicles`` (ผลจาก ``/vehicles`` ทั้ง record) ให้ส่งเข้ามาซ้ำได้ตอน
    backfill หลายวัน เพื่อไม่ต้องดึงรายชื่อรถใหม่ทุกวัน (คล้าย ``plates`` ของ terminus แต่ที่นี่
    ประหยัดกว่ามาก เพราะรายชื่อรถถูกใช้เป็น path param ของทุกคำขอในวันนั้น)
    """
    target = parse_date(day)
    started_at = now_utc()
    api = client or CartrackClient()
    # โหลด vehicle_master ครั้งเดียวแล้วใช้ซ้ำ (backfill หลายวันจะส่งตัวเดิมเข้ามา)
    lookup = master or VehicleMasterLookup()

    ensure_indexes()
    log.info("Ingesting CARTRACK daily distance for %s", date_key(target))

    try:
        fleet = vehicles if vehicles is not None else api.get_vehicles()
        rows = api.get_daily_distance(target, fleet) if fleet else []
        documents = [map_cartrack_distance(row, target, lookup) for row in rows]

        result = CartrackIngestResult(
            date=date_key(target),
            distance=_upsert(distance_cartrack_collection(), documents),
            vehicles_in_master=len(lookup),
            plates_without_master=sorted(lookup.unmatched_plates),
        )
    except Exception as exc:
        _log_etl_run("cartrack", target, "error", started_at, error=exc)
        raise
    _log_etl_run("cartrack", target, "success", started_at, result=result.as_dict())

    log.info(
        "Done %s — distance_cartrack %s/%s, ไม่มีใน master %s คัน",
        result.date,
        result.distance.written,
        result.distance.fetched,
        len(result.plates_without_master),
    )
    return result


def ingest_cartrack_range(start: str | date, end: str | date) -> list[CartrackIngestResult]:
    """Backfill an inclusive date range, one day at a time.

    ต่างจาก ``ingest_terminus_range``/``ingest_dtc_range`` ที่ยิงเป็นก้อนใหญ่แล้วค่อยกลุ่ม
    ตามวัน — odometer ของ Cartrack รับช่วงได้ถึง 31 วันก็จริง แต่คืน "ระยะทางรวมทั้งช่วง"
    ค่าเดียวโดยไม่แยกรายวัน จึงรวบไม่ได้ ต้องวนทีละวันเท่านั้น
    รายชื่อรถกับ vehicle_master โหลดครั้งเดียวแล้วใช้ซ้ำทุกวันเพื่อลดจำนวนคำขอ

    วันที่ ingest ไม่สำเร็จจะถูกข้ามแล้วไปต่อวันถัดไป ไม่ล้มทั้ง backfill — ช่วงย้อนหลังยาวๆ
    ใช้เวลาหลายชั่วโมงและยิง API หลักพันครั้ง สะดุดกลางทางแล้วต้องเริ่มใหม่ทั้งหมดไม่คุ้ม
    (แต่ละวันมี etl_log บันทึก error ไว้แล้วจาก ``ingest_cartrack_day`` — รันซ้ำเฉพาะวันนั้น
    ได้ด้วย ``--date`` เพราะ upsert เป็น idempotent)
    """
    from datetime import timedelta

    first, last = parse_date(start), parse_date(end)
    if first > last:
        first, last = last, first

    api = CartrackClient()
    lookup = VehicleMasterLookup()
    fleet = api.get_vehicles()

    total_days = (last - first).days + 1
    results: list[CartrackIngestResult] = []
    failed: list[str] = []
    current = first
    while current <= last:
        day_number = (current - first).days + 1
        log.info("CARTRACK backfill %s/%s — %s", day_number, total_days, date_key(current))
        try:
            results.append(
                ingest_cartrack_day(current, client=api, master=lookup, vehicles=fleet)
            )
        except Exception as exc:
            failed.append(date_key(current))
            log.error("ข้าม %s — ingest ไม่สำเร็จ: %s", date_key(current), exc)
        current += timedelta(days=1)

    log.info(
        "Done CARTRACK backfill %s..%s — สำเร็จ %s/%s วัน, %s คัน, รวม %s กม.",
        date_key(first),
        date_key(last),
        len(results),
        total_days,
        len(fleet),
        round(sum(r.distance.written for r in results)),
    )
    if failed:
        log.warning("วันที่ต้องรันซ้ำ (%s วัน): %s", len(failed), ", ".join(failed))
    return results
