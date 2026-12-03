"""Daily BESTTECH (bestgeosystem.com — รถโม่ปูน/คอนกรีต) ingest job.

Run standalone:

    python -m jobs.daily_besttech                 # yesterday
    python -m jobs.daily_besttech --date 2026-08-23
    python -m jobs.daily_besttech --start 2026-08-01 --end 2026-08-23
    python -m jobs.daily_besttech --dry-run        # fetch + map, write nothing

Ingests both BESTTECH endpoints into their own collections in one run:
    concrete_vehicle_daily -> drivinglog_besttech (1 doc / vehicle / day; fallback /history odometer)
    concrete_do            -> do_besttech (1 doc / delivery-order ticket)

Exits non-zero on failure so the scheduler can flag a bad run.
(ยังไม่ผูก schedule ใดๆ — รันมือ/เรียกผ่าน API เท่านั้นในตอนนี้)
"""

import argparse
import json
import logging
import sys

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parent.parent))

from app.config import settings  # noqa: E402
from app.services.besttech import (  # noqa: E402
    BesttechClient,
    map_concrete_do,
    map_vehicle_daily,
    pick_vehicle_daily,
)
from app.services.ingest import (  # noqa: E402
    ingest_besttech_day,
    ingest_besttech_range,
    log_job_failure,
)
from app.services.vehicle_master import VehicleMasterLookup  # noqa: E402
from app.utils.dates import date_key, parse_date  # noqa: E402

log = logging.getLogger("daily_besttech")


def _dry_run(day) -> dict:
    api = BesttechClient()
    master = VehicleMasterLookup()

    vehicle_rows, plate_by_code = pick_vehicle_daily(api.get_vehicle_daily_from_history(day))
    drivinglog_documents = [map_vehicle_daily(row, day, master) for row in vehicle_rows]

    do_rows = api.get_do_report(day)
    for row in do_rows:
        row["_plate_raw"] = plate_by_code.get(row.get("vehicle_no"))
    do_documents = [map_concrete_do(row, day, master) for row in do_rows]

    return {
        "date": date_key(day),
        "dry_run": True,
        "vehicles_in_master": len(master),
        "plates_without_master": sorted(master.unmatched_plates),
        "drivinglog": {
            "fetched": len(drivinglog_documents),
            "sample": drivinglog_documents[0] if drivinglog_documents else None,
        },
        "do": {
            "fetched": len(do_documents),
            "sample": do_documents[0] if do_documents else None,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="BESTTECH concrete GPS → MongoDB daily ingest")
    parser.add_argument("--date", help="YYYY-MM-DD (default: yesterday, Asia/Bangkok)")
    parser.add_argument("--start", help="Backfill start date, YYYY-MM-DD")
    parser.add_argument("--end", help="Backfill end date, YYYY-MM-DD")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and map without writing")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    # Thai plates/site names must survive a cp1252 Windows console.
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        # อยู่ใน try ด้วย เพื่อให้ secret ที่หายไปถูกบันทึกลง etl_log แทนที่จะเงียบหายไปเฉยๆ
        settings.require_besttech()
        if args.start or args.end:
            if not (args.start and args.end):
                parser.error("--start and --end must be used together")
            payload = {"results": [r.as_dict() for r in ingest_besttech_range(args.start, args.end)]}
        elif args.dry_run:
            payload = _dry_run(parse_date(args.date))
        else:
            payload = ingest_besttech_day(args.date).as_dict()
    except Exception as exc:
        log.exception("Daily BESTTECH ingest failed: %s", exc)
        # --dry-run ไม่แตะข้อมูลจริง จึงไม่ควรทิ้งร่องรอยใน etl_log
        if not args.dry_run:
            log_job_failure("besttech", args.start or args.date, exc)
        return 1

    print(json.dumps(payload, indent=2, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
