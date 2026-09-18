"""FastAPI app — manual ingest trigger + read API over the GPS collections.

No scheduler is wired here on purpose: the daily 09:00 run is handled by
``jobs/daily_gps.py`` once the schedule is approved.
"""

import logging

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

from app.config import settings
from app.mongodb import (
    distance_collection,
    do_besttech_collection,
    drivinglog_besttech_collection,
    drivinglog_dtc_collection,
    drivinglog_hino_collection,
    drivinglog_thaitracking_collection,
    ensure_indexes,
    etl_log_collection,
    ping,
    violation_collection,
)
from app.services.besttech import BesttechError
from app.services.dtc import DtcError
from app.services.hino import HinoError
from app.services.ingest import (
    ingest_besttech_day,
    ingest_besttech_range,
    ingest_day,
    ingest_dtc_day,
    ingest_dtc_range,
    ingest_hino_day,
    ingest_hino_range,
    ingest_range,
    ingest_thaitracking_day,
    ingest_thaitracking_range,
)
from app.services.songdee import SongdeeError
from app.services.thaitracking import ThaiTrackingError
from app.utils.dates import date_key, parse_date, yesterday_local

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

app = FastAPI(
    title="GPS Tracking API",
    version="1.0.0",
    description="SONGDEE GPS + HINO CONNECT → MongoDB (db: gps)",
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
        "collections": [
            settings.COLLECTION_VIOLATION,
            settings.COLLECTION_DISTANCE,
            settings.COLLECTION_DRIVINGLOG_HINO,
            settings.COLLECTION_DRIVINGLOG_THAITRACKING,
            settings.COLLECTION_DRIVINGLOG_DTC,
            settings.COLLECTION_DRIVINGLOG_BESTTECH,
            settings.COLLECTION_DO_BESTTECH,
        ],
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


@app.post("/ingest/hino", summary="Fetch one day from HINO CONNECT and upsert into MongoDB")
def run_hino_ingest(
    date: str | None = Query(None, description="YYYY-MM-DD — defaults to yesterday"),
) -> dict:
    try:
        return ingest_hino_day(date).as_dict()
    except HinoError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/ingest/hino/range", summary="Backfill an inclusive date range from HINO CONNECT")
def run_hino_backfill(
    start: str = Query(..., description="YYYY-MM-DD"),
    end: str = Query(..., description="YYYY-MM-DD"),
) -> dict:
    try:
        results = ingest_hino_range(start, end)
    except HinoError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"days": len(results), "results": [r.as_dict() for r in results]}


@app.post("/ingest/thaitracking", summary="Fetch one day from THAI TRACKING and upsert into MongoDB")
def run_thaitracking_ingest(
    date: str | None = Query(None, description="YYYY-MM-DD — defaults to yesterday"),
) -> dict:
    try:
        return ingest_thaitracking_day(date).as_dict()
    except ThaiTrackingError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/ingest/thaitracking/range", summary="Backfill an inclusive date range from THAI TRACKING")
def run_thaitracking_backfill(
    start: str = Query(..., description="YYYY-MM-DD"),
    end: str = Query(..., description="YYYY-MM-DD"),
) -> dict:
    try:
        results = ingest_thaitracking_range(start, end)
    except ThaiTrackingError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"days": len(results), "results": [r.as_dict() for r in results]}


@app.post("/ingest/dtc", summary="Fetch one day from DTC (gps.dtc.co.th) and upsert into MongoDB")
def run_dtc_ingest(
    date: str | None = Query(None, description="YYYY-MM-DD — defaults to yesterday"),
) -> dict:
    try:
        return ingest_dtc_day(date).as_dict()
    except DtcError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/ingest/dtc/range", summary="Backfill an inclusive date range from DTC (gps.dtc.co.th)")
def run_dtc_backfill(
    start: str = Query(..., description="YYYY-MM-DD"),
    end: str = Query(..., description="YYYY-MM-DD"),
) -> dict:
    try:
        results = ingest_dtc_range(start, end)
    except DtcError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"days": len(results), "results": [r.as_dict() for r in results]}


@app.post("/ingest/besttech", summary="Fetch one day from BESTTECH and upsert into MongoDB")
def run_besttech_ingest(
    date: str | None = Query(None, description="YYYY-MM-DD — defaults to yesterday"),
) -> dict:
    try:
        return ingest_besttech_day(date).as_dict()
    except BesttechError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/ingest/besttech/range", summary="Backfill an inclusive date range from BESTTECH")
def run_besttech_backfill(
    start: str = Query(..., description="YYYY-MM-DD"),
    end: str = Query(..., description="YYYY-MM-DD"),
) -> dict:
    try:
        results = ingest_besttech_range(start, end)
    except BesttechError as exc:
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


@app.get("/hino/drivinglog")
def list_drivinglog_hino(
    month: str | None = Query(None, description="เดือนเดียว รูปแบบ YYYY-MM เช่น 2026-08"),
    date_from: str | None = Query(None),
    date_to: str | None = Query(None),
    vehicle_no: str | None = Query(None, description="Normalised plate, e.g. สบ.72-5712"),
    branch: str | None = Query(None, description="สาขา เช่น สระบุรี (จาก vehicle_master)"),
    fleet: str | None = Query(None, description="ฟลีท เช่น Cpac ML (จาก vehicle_master)"),
    plant: str | None = Query(None, description="โรงงาน (จาก vehicle_master)"),
    brand: str | None = Query(None, description="ยี่ห้อรถ (จาก vehicle_master)"),
    limit: int = Query(200, ge=1, le=2000),
    skip: int = Query(0, ge=0),
) -> dict:
    return _query(
        drivinglog_hino_collection(), date_from, date_to, vehicle_no, limit, skip,
        month, branch, fleet, plant, brand,
    )


@app.get("/thaitracking/drivinglog")
def list_drivinglog_thaitracking(
    month: str | None = Query(None, description="เดือนเดียว รูปแบบ YYYY-MM เช่น 2026-08"),
    date_from: str | None = Query(None),
    date_to: str | None = Query(None),
    vehicle_no: str | None = Query(None, description="Normalised plate, e.g. สบ.71-2035"),
    branch: str | None = Query(None, description="สาขา เช่น สระบุรี (จาก vehicle_master)"),
    fleet: str | None = Query(None, description="ฟลีท เช่น Cpac ML (จาก vehicle_master)"),
    plant: str | None = Query(None, description="โรงงาน (จาก vehicle_master)"),
    brand: str | None = Query(None, description="ยี่ห้อรถ (จาก vehicle_master)"),
    limit: int = Query(200, ge=1, le=2000),
    skip: int = Query(0, ge=0),
) -> dict:
    return _query(
        drivinglog_thaitracking_collection(), date_from, date_to, vehicle_no, limit, skip,
        month, branch, fleet, plant, brand,
    )


@app.get("/dtc/drivinglog")
def list_drivinglog_dtc(
    month: str | None = Query(None, description="เดือนเดียว รูปแบบ YYYY-MM เช่น 2026-08"),
    date_from: str | None = Query(None),
    date_to: str | None = Query(None),
    vehicle_no: str | None = Query(None, description="Normalised plate, e.g. สบ.71-2035"),
    branch: str | None = Query(None, description="สาขา เช่น สระบุรี (จาก vehicle_master)"),
    fleet: str | None = Query(None, description="ฟลีท เช่น Cpac ML (จาก vehicle_master)"),
    plant: str | None = Query(None, description="โรงงาน (จาก vehicle_master)"),
    brand: str | None = Query(None, description="ยี่ห้อรถ (จาก vehicle_master)"),
    limit: int = Query(200, ge=1, le=2000),
    skip: int = Query(0, ge=0),
) -> dict:
    return _query(
        drivinglog_dtc_collection(), date_from, date_to, vehicle_no, limit, skip,
        month, branch, fleet, plant, brand,
    )


@app.get("/besttech/distance", summary="ระยะทางรายวันของรถโม่ปูน BESTTECH (1 แถว/คัน/วัน)")
def list_distance_besttech(
    date: str | None = Query(None, description="วันเดียว รูปแบบ YYYY-MM-DD เช่น 2026-09-13"),
    month: str | None = Query(None, description="เดือนเดียว รูปแบบ YYYY-MM เช่น 2026-09"),
    date_from: str | None = Query(None),
    date_to: str | None = Query(None),
    vehicle_no: str | None = Query(None, description="Normalised plate, e.g. สบ.71-1569"),
    branch: str | None = Query(None, description="สาขา (จาก vehicle_master)"),
    fleet: str | None = Query(None, description="ฟลีท (จาก vehicle_master)"),
    plant: str | None = Query(None, description="โรงงาน (จาก vehicle_master)"),
    brand: str | None = Query(None, description="ยี่ห้อรถ (จาก vehicle_master)"),
    limit: int = Query(200, ge=1, le=2000),
    skip: int = Query(0, ge=0),
) -> dict:
    """``date`` เป็นทางลัดของวันเดียว — เทียบเท่า ``date_from=date_to=<date>``"""
    if date:
        date_from = date_to = date
    return _query(
        drivinglog_besttech_collection(), date_from, date_to, vehicle_no, limit, skip,
        month, branch, fleet, plant, brand,
    )


@app.get("/besttech/distance/summary", summary="สรุประยะทางรวม BESTTECH ของช่วงที่เลือก")
def summary_distance_besttech(
    date: str | None = Query(None, description="วันเดียว รูปแบบ YYYY-MM-DD เช่น 2026-09-13"),
    month: str | None = Query(None, description="เดือนเดียว รูปแบบ YYYY-MM"),
    date_from: str | None = Query(None),
    date_to: str | None = Query(None),
    branch: str | None = Query(None),
    fleet: str | None = Query(None),
) -> dict:
    """ยอดรวมระยะทาง (กม.) + จำนวนคัน ของช่วงที่เลือก — ไว้ทำ dashboard โดยไม่ต้องดึงทุกแถว"""
    if date:
        date_from = date_to = date
    criteria: dict = {}
    if month:
        criteria["etl_months"] = month
    if branch:
        criteria["branch"] = branch
    if fleet:
        criteria["fleet"] = fleet
    if date_from or date_to:
        window: dict = {}
        if date_from:
            window["$gte"] = date_key(parse_date(date_from))
        if date_to:
            window["$lte"] = date_key(parse_date(date_to))
        criteria["date_key"] = window

    pipeline = [
        {"$match": criteria},
        {
            "$group": {
                "_id": None,
                "vehicles": {"$addToSet": "$vehicle_no"},
                "documents": {"$sum": 1},
                "total_distance_km": {"$sum": "$distance_km"},
                "total_volume": {"$sum": "$volume"},
                "total_number_of_job": {"$sum": "$number_of_job"},
                "total_engine_on_minutes": {"$sum": "$engine_on_minutes"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "documents": 1,
                "vehicles": {"$size": "$vehicles"},
                "total_distance_km": {"$round": ["$total_distance_km", 2]},
                "total_volume": {"$round": ["$total_volume", 2]},
                "total_number_of_job": 1,
                "total_engine_on_minutes": 1,
            }
        },
    ]
    rows = list(drivinglog_besttech_collection().aggregate(pipeline))
    totals = rows[0] if rows else {
        "documents": 0,
        "vehicles": 0,
        "total_distance_km": 0,
        "total_volume": 0,
        "total_number_of_job": 0,
        "total_engine_on_minutes": 0,
    }
    return {"filter": {"date_from": date_from, "date_to": date_to, "month": month,
                       "branch": branch, "fleet": fleet}, **totals}


@app.get("/besttech/do", summary="ใบส่งคอนกรีต (delivery order) ของ BESTTECH")
def list_do_besttech(
    date: str | None = Query(None, description="วันเดียว รูปแบบ YYYY-MM-DD เช่น 2026-09-13"),
    month: str | None = Query(None, description="เดือนเดียว รูปแบบ YYYY-MM"),
    date_from: str | None = Query(None),
    date_to: str | None = Query(None),
    vehicle_no: str | None = Query(None),
    branch: str | None = Query(None),
    fleet: str | None = Query(None),
    plant: str | None = Query(None),
    brand: str | None = Query(None),
    limit: int = Query(200, ge=1, le=2000),
    skip: int = Query(0, ge=0),
) -> dict:
    if date:
        date_from = date_to = date
    return _query(
        do_besttech_collection(), date_from, date_to, vehicle_no, limit, skip,
        month, branch, fleet, plant, brand,
    )


@app.get("/gps/status", summary="Latest ingested day per collection (SONGDEE + HINO + THAI TRACKING + DTC + BESTTECH)")
def ingest_status() -> dict:
    out = {"expected_latest": date_key(yesterday_local())}
    for name, collection in (
        ("violation", violation_collection()),
        ("distance", distance_collection()),
        ("drivinglog_hino", drivinglog_hino_collection()),
        ("drivinglog_thaitracking", drivinglog_thaitracking_collection()),
        ("drivinglog_dtc", drivinglog_dtc_collection()),
        ("drivinglog_besttech", drivinglog_besttech_collection()),
        ("do_besttech", do_besttech_collection()),
    ):
        latest = collection.find_one({}, {"_id": 0, "date_key": 1}, sort=[("date_key", -1)])
        out[name] = {
            "documents": collection.estimated_document_count(),
            "latest_date": latest["date_key"] if latest else None,
        }
    return out


@app.get("/etl/log", summary="ประวัติผลการ ingest รายวัน (success/error) ของทุก source")
def list_etl_log(
    source: str | None = Query(None, description="songdee | hino | thaitracking | dtc | besttech"),
    status: str | None = Query(None, description="success หรือ error"),
    month: str | None = Query(None, description="เดือนเดียว รูปแบบ YYYY-MM เช่น 2026-08"),
    date_from: str | None = Query(None),
    date_to: str | None = Query(None),
    limit: int = Query(200, ge=1, le=2000),
    skip: int = Query(0, ge=0),
) -> dict:
    criteria: dict = {}
    if source:
        criteria["source"] = source
    if status:
        criteria["status"] = status
    if month:
        criteria["etl_months"] = month
    if date_from or date_to:
        window: dict = {}
        if date_from:
            window["$gte"] = date_key(parse_date(date_from))
        if date_to:
            window["$lte"] = date_key(parse_date(date_to))
        criteria["date_key"] = window

    collection = etl_log_collection()
    cursor = (
        collection.find(criteria, {"_id": 0})
        .sort([("finished_at", -1)])
        .skip(skip)
        .limit(limit)
    )
    return {"count": collection.count_documents(criteria), "items": list(cursor)}


@app.get("/etl/log/summary", summary="สรุปสถานะล่าสุดของแต่ละ source ต่อวัน (ไว้ทำ dashboard/alert)")
def etl_log_summary(
    days: int = Query(14, ge=1, le=90, description="ย้อนหลังกี่วัน"),
) -> dict:
    """สถานะของการรันล่าสุด (ไม่ใช่ทุก attempt) ต่อ (source, date_key) ในช่วง N วันล่าสุด —
    ถ้าวันไหน retry แล้วสำเร็จทีหลัง จะเห็นแค่ผลลัพธ์ล่าสุดของวันนั้น ไม่ใช่ประวัติทั้งหมด
    (ดูประวัติทุก attempt ได้ที่ ``/etl/log``)
    """
    from datetime import timedelta

    since = date_key(yesterday_local() - timedelta(days=days - 1))
    collection = etl_log_collection()
    pipeline = [
        {"$match": {"date_key": {"$gte": since}}},
        {"$sort": {"finished_at": 1}},
        {
            "$group": {
                "_id": {"source": "$source", "date_key": "$date_key"},
                "status": {"$last": "$status"},
                # "job" = พังก่อนเริ่มดึงข้อมูล (secret/auth), "ingest" = พังระหว่างดึง/เขียน
                "stage": {"$last": "$stage"},
                # เขียนลง collection ไหนจริง — ไว้จับเคส env ตั้งไม่ตรงกันระหว่าง CI กับ dev
                "collections": {"$last": "$collections"},
                # รันผ่านแต่ได้ 0 แถว — ต้องเห็นบน dashboard ด้วย ไม่งั้นจะเงียบเหมือนเคส TERMINUS
                "is_empty": {"$last": "$is_empty"},
                "finished_at": {"$last": "$finished_at"},
                "error_message": {"$last": "$error_message"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "source": "$_id.source",
                "date_key": "$_id.date_key",
                "status": 1,
                "stage": 1,
                "collections": 1,
                "is_empty": 1,
                "finished_at": 1,
                "error_message": 1,
            }
        },
        {"$sort": {"date_key": -1, "source": 1}},
    ]
    return {"since": since, "items": list(collection.aggregate(pipeline))}
