"""FastAPI app — manual ingest trigger + read API over the GPS collections.

No scheduler is wired here on purpose: the daily 09:00 run is handled by
``jobs/daily_gps.py`` once the schedule is approved.
"""

import logging

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

from app.config import settings
from app.mongodb import distance_collection, ensure_indexes, ping, violation_collection
from app.services.ingest import ingest_day, ingest_range
from app.services.songdee import SongdeeError
from app.utils.dates import date_key, parse_date, yesterday_local

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

app = FastAPI(
    title="GPS Tracking API",
    version="1.0.0",
    description="SONGDEE GPS → MongoDB (db: gps)",
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def on_startup() -> None:
    try:
        ensure_indexes()
    except Exception as exc:  # keep the API usable even if Mongo is briefly down
        logging.getLogger(__name__).warning("ensure_indexes failed at startup: %s", exc)


@app.get("/")
def root() -> dict:
    return {"service": "gps-tracking", "db": settings.MONGO_DB, "status": "ok"}


@app.get("/health")
def health() -> dict:
    try:
        ping()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"MongoDB unreachable: {exc}") from exc
    return {
        "status": "ok",
        "mongo": "ok",
        "db": settings.MONGO_DB,
        "collections": [settings.COLLECTION_VIOLATION, settings.COLLECTION_DISTANCE],
    }


@app.post("/ingest/gps", summary="Fetch one day from SONGDEE and upsert into MongoDB")
def run_ingest(
    date: str | None = Query(None, description="YYYY-MM-DD — defaults to yesterday"),
) -> dict:
    try:
        return ingest_day(date).as_dict()
    except SongdeeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/ingest/gps/range", summary="Backfill an inclusive date range")
def run_backfill(
    start: str = Query(..., description="YYYY-MM-DD"),
    end: str = Query(..., description="YYYY-MM-DD"),
) -> dict:
    try:
        results = ingest_range(start, end)
    except SongdeeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"days": len(results), "results": [r.as_dict() for r in results]}


def _query(
    collection,
    date_from,
    date_to,
    vehicle_no,
    limit,
    skip,
    month=None,
    branch=None,
    fleet=None,
    plant=None,
    brand=None,
):
    criteria: dict = {}
    if month:
        # ทางลัดสำหรับรายงานรายเดือน — ตรงกับ index idx_month_vehicle
        criteria["etl_months"] = month
    # ฟิลด์จาก master_data.vehicle_master
    for name, value in (("branch", branch), ("fleet", fleet), ("plant", plant), ("brand", brand)):
        if value:
            criteria[name] = value
    if date_from or date_to:
        window: dict = {}
        if date_from:
            window["$gte"] = date_key(parse_date(date_from))
        if date_to:
            window["$lte"] = date_key(parse_date(date_to))
        criteria["date_key"] = window
    if vehicle_no:
        criteria["vehicle_no"] = vehicle_no

    cursor = (
        collection.find(criteria, {"_id": 0})
        .sort([("date_key", -1), ("vehicle_no", 1)])
        .skip(skip)
        .limit(limit)
    )
    return {"count": collection.count_documents(criteria), "items": list(cursor)}


@app.get("/gps/violations")
def list_violations(
    month: str | None = Query(None, description="เดือนเดียว รูปแบบ YYYY-MM เช่น 2026-08"),
    date_from: str | None = Query(None),
    date_to: str | None = Query(None),
    vehicle_no: str | None = Query(None, description="Normalised plate, e.g. สบ.73-3483"),
    branch: str | None = Query(None, description="สาขา เช่น สระบุรี (จาก vehicle_master)"),
    fleet: str | None = Query(None, description="ฟลีท เช่น Cpac ML (จาก vehicle_master)"),
    plant: str | None = Query(None, description="โรงงาน (จาก vehicle_master)"),
    brand: str | None = Query(None, description="ยี่ห้อรถ (จาก vehicle_master)"),
    limit: int = Query(200, ge=1, le=2000),
    skip: int = Query(0, ge=0),
) -> dict:
    return _query(
        violation_collection(), date_from, date_to, vehicle_no, limit, skip,
        month, branch, fleet, plant, brand,
    )


@app.get("/gps/distances")
def list_distances(
    month: str | None = Query(None, description="เดือนเดียว รูปแบบ YYYY-MM เช่น 2026-08"),
    date_from: str | None = Query(None),
    date_to: str | None = Query(None),
    vehicle_no: str | None = Query(None, description="Normalised plate, e.g. สบ.71-0043"),
    branch: str | None = Query(None, description="สาขา เช่น สระบุรี (จาก vehicle_master)"),
    fleet: str | None = Query(None, description="ฟลีท เช่น Cpac ML (จาก vehicle_master)"),
    plant: str | None = Query(None, description="โรงงาน (จาก vehicle_master)"),
    brand: str | None = Query(None, description="ยี่ห้อรถ (จาก vehicle_master)"),
    limit: int = Query(200, ge=1, le=2000),
    skip: int = Query(0, ge=0),
) -> dict:
    return _query(
        distance_collection(), date_from, date_to, vehicle_no, limit, skip,
        month, branch, fleet, plant, brand,
    )


@app.get("/gps/status", summary="Latest ingested day per collection")
def ingest_status() -> dict:
    out = {"expected_latest": date_key(yesterday_local())}
    for name, collection in (
        ("violation", violation_collection()),
        ("distance", distance_collection()),
    ):
        latest = collection.find_one({}, {"_id": 0, "date_key": 1}, sort=[("date_key", -1)])
        out[name] = {
            "documents": collection.estimated_document_count(),
            "latest_date": latest["date_key"] if latest else None,
        }
    return out
