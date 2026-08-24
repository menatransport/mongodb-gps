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

from app.mongodb import (
    distance_collection,
    drivinglog_dtc_collection,
    drivinglog_hino_collection,
    drivinglog_thaitracking_collection,
    ensure_indexes,
    etl_log_collection,
    violation_collection,
)
from app.services.dtc import DtcClient, map_summary_trip as map_dtc_log
from app.services.hino import HinoClient, map_driving_log
from app.services.songdee import SongdeeClient, map_distance, map_violation
from app.services.thaitracking import ThaiTrackingClient, map_drivinglog as map_thaitracking_log
from app.services.vehicle_master import VehicleMasterLookup
from app.utils.dates import date_key, month_key, now_utc, parse_date

log = logging.getLogger(__name__)


def _log_etl_run(
    source: str,
    day: date,
    status: str,
    started_at,
    result: dict | None = None,
    error: Exception | None = None,
) -> None:
    """บันทึกผลการ ingest 1 วันของ 1 source ลง ``etl_log`` — append-only (insert ทุกครั้ง
    ไม่ upsert) เพื่อให้เห็นประวัติการรันทุกรอบ รวมถึงรอบที่ error ก่อนจะสำเร็จในภายหลัง

    การเขียน log เองต้องไม่ทำให้ ingest ที่ทำสำเร็จ/ล้มเหลวอยู่แล้วพังซ้ำ — ถ้า insert ไม่ผ่าน
    (เช่น Mongo สะดุดชั่วคราว) แค่ log ข้อผิดพลาดไว้ ไม่ raise ทับของเดิม
    """
    finished_at = now_utc()
    document = {
        "source": source,
        "date_key": date_key(day),
        "etl_months": month_key(day),
        "status": status,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": round((finished_at - started_at).total_seconds(), 3),
        "result": result,
        "error_type": type(error).__name__ if error else None,
        "error_message": str(error) if error else None,
    }
    try:
        etl_log_collection().insert_one(document)
    except Exception:
        log.exception("Failed to write etl_log for source=%s date=%s", source, date_key(day))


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
