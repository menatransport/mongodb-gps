"""Ingest orchestration: fetch a day from SONGDEE, upsert into MongoDB.

Upserts are keyed on ``(date_key, vehicle_no)`` so re-running a day is safe —
it refreshes the existing rows instead of appending duplicates.
"""

import logging
from dataclasses import asdict, dataclass, field
from datetime import date

from pymongo import UpdateOne
from pymongo.collection import Collection

from app.mongodb import distance_collection, ensure_indexes, violation_collection
from app.services.songdee import SongdeeClient, map_distance, map_violation
from app.services.vehicle_master import VehicleMasterLookup
from app.utils.dates import date_key, now_utc, parse_date

log = logging.getLogger(__name__)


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
    api = client or SongdeeClient()
    # โหลด vehicle_master ครั้งเดียวแล้วใช้ซ้ำ (backfill หลายวันจะส่งตัวเดิมเข้ามา)
    lookup = master or VehicleMasterLookup()

    ensure_indexes()
    log.info("Ingesting SONGDEE GPS for %s", date_key(target))

    violations = [map_violation(row, target, lookup) for row in api.get_violations(target)]
    distances = [map_distance(row, target, lookup) for row in api.get_distances(target)]

    result = IngestResult(
        date=date_key(target),
        violation=_upsert(violation_collection(), violations),
        distance=_upsert(distance_collection(), distances),
        vehicles_in_master=len(lookup),
        plates_without_master=sorted(lookup.unmatched_plates),
    )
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
