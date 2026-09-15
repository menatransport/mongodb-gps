"""Daily NOSTRA driving-distance ingest job.

Reads daily odometer snapshots from ``nostra.currentLocation`` (a MongoDB
collection in a separate db on the same cluster — no external REST API) and
stores the day's distance-per-vehicle into ``gps.drivinglog_nostra``. See
app/services/nostra.py for why distance = mileage(day+1 snapshot) -
mileage(day snapshot).

Run standalone:

    python -m jobs.daily_nostra                 # yesterday
    python -m jobs.daily_nostra --date 2026-08-23
    python -m jobs.daily_nostra --start 2026-08-01 --end 2026-08-23
    python -m jobs.daily_nostra --dry-run        # fetch + map, write nothing

Exits non-zero on failure so the scheduler can flag a bad run.
(ยังไม่ผูก schedule ใดๆ — รันมือ/เรียกผ่าน API เท่านั้นในตอนนี้)
"""

import argparse
import json
import logging
import sys

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parent.parent))

from app.config import settings  # noqa: E402
from app.services.ingest import (  # noqa: E402
    ingest_nostra_day,
    ingest_nostra_range,
    log_job_failure,
)
from app.services.nostra import NostraClient, map_daily_distance  # noqa: E402
from app.services.vehicle_master import VehicleMasterLookup  # noqa: E402
from app.utils.dates import date_key, parse_date  # noqa: E402

log = logging.getLogger("daily_nostra")


def _dry_run(day) -> dict:
    api = NostraClient()
    master = VehicleMasterLookup()
    rows = api.get_daily_distance(day)
    documents = [map_daily_distance(r, day, master) for r in rows]
    return {
        "date": date_key(day),
        "dry_run": True,
        "vehicles_in_master": len(master),
        "plates_without_master": sorted(master.unmatched_plates),
        "drivinglog": {
            "fetched": len(documents),
            "sample": documents[0] if documents else None,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="NOSTRA daily distance → MongoDB daily ingest")
    parser.add_argument("--date", help="YYYY-MM-DD (default: yesterday, Asia/Bangkok)")
    parser.add_argument("--start", help="Backfill start date, YYYY-MM-DD")
    parser.add_argument("--end", help="Backfill end date, YYYY-MM-DD")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and map without writing")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    # Thai plates must survive a cp1252 Windows console.
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        # อยู่ใน try ด้วย เพื่อให้ secret ที่หายไปถูกบันทึกลง etl_log แทนที่จะเงียบหายไปเฉยๆ
        settings.require_nostra()
        if args.start or args.end:
            if not (args.start and args.end):
                parser.error("--start and --end must be used together")
            payload = {"results": [r.as_dict() for r in ingest_nostra_range(args.start, args.end)]}
        elif args.dry_run:
            payload = _dry_run(parse_date(args.date))
        else:
            payload = ingest_nostra_day(args.date).as_dict()
    except Exception as exc:
        log.exception("Daily NOSTRA ingest failed: %s", exc)
        # --dry-run ไม่แตะข้อมูลจริง จึงไม่ควรทิ้งร่องรอยใน etl_log
        if not args.dry_run:
            log_job_failure("nostra", args.start or args.date, exc)
        return 1

    print(json.dumps(payload, indent=2, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
