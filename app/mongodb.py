"""MongoDB client, collection accessors and index management."""

import logging
from functools import lru_cache

from pymongo import ASCENDING, MongoClient
from pymongo.collection import Collection
from pymongo.database import Database

from app.config import settings

log = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def get_client() -> MongoClient:
    if not settings.MONGO_URI:
        raise RuntimeError("MONGO_URI is not set")
    return MongoClient(
        settings.MONGO_URI,
        serverSelectionTimeoutMS=15_000,
        connectTimeoutMS=15_000,
        retryWrites=True,
        tz_aware=True,
    )


def get_db() -> Database:
    return get_client()[settings.MONGO_DB]


def violation_collection() -> Collection:
    return get_db()[settings.COLLECTION_VIOLATION]


def distance_collection() -> Collection:
    return get_db()[settings.COLLECTION_DISTANCE]


def ensure_indexes() -> None:
    """Create the indexes the ingest and query paths rely on.

    ``(date_key, vehicle_no)`` is unique so re-running a day upserts in place
    instead of duplicating rows.
    """
    for collection in (violation_collection(), distance_collection()):
        collection.create_index(
            [("date_key", ASCENDING), ("vehicle_no", ASCENDING)],
            unique=True,
            name="uniq_date_vehicle",
        )
        collection.create_index([("date", ASCENDING)], name="idx_date")
        collection.create_index(
            [("vehicle_no", ASCENDING), ("date", ASCENDING)], name="idx_vehicle_date"
        )
        # รายงานรายเดือน: find({etl_months: "2026-08"}) / group ตามคัน
        collection.create_index(
            [("etl_months", ASCENDING), ("vehicle_no", ASCENDING)],
            name="idx_month_vehicle",
        )
        # รายงานรายเดือนแยกตามสาขา/ฟลีท (ฟิลด์จาก vehicle_master)
        collection.create_index(
            [("etl_months", ASCENDING), ("branch", ASCENDING)], name="idx_month_branch"
        )
        collection.create_index(
            [("etl_months", ASCENDING), ("fleet", ASCENDING)], name="idx_month_fleet"
        )
    log.info("MongoDB indexes ensured on db=%s", settings.MONGO_DB)


def ping() -> bool:
    get_client().admin.command("ping")
    return True
