"""Daily CARTRACK Fleet API distance ingest job.

Run standalone:

    python -m jobs.daily_cartrack                 # yesterday
    python -m jobs.daily_cartrack --date 2026-08-31
    python -m jobs.daily_cartrack --start 2026-08-01 --end 2026-08-31
    python -m jobs.daily_cartrack --dry-run        # fetch + map, write nothing

Exits non-zero on failure so the scheduler can flag a bad run.
"""

import argparse
import json
import logging
import sys

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parent.parent))

from app.config import settings  # noqa: E402
from app.services.cartrack import CartrackClient, map_distance  # noqa: E402
from app.services.ingest import (  # noqa: E402
    ingest_cartrack_day,
    ingest_cartrack_range,
    log_job_failure,
)
from app.services.vehicle_master import VehicleMasterLookup  # noqa: E402
from app.utils.dates import date_key, parse_date  # noqa: E402

log = logging.getLogger("daily_cartrack")


def _dry_run(day) -> dict:
    api = CartrackClient()
    master = VehicleMasterLookup()
    fleet = api.get_vehicles()
    rows = api.get_daily_distance(day, fleet) if fleet else []
    documents = [map_distance(r, day, master) for r in rows]
    return {
        "date": date_key(day),
        "dry_run": True,
        "vehicles_fetched": len(fleet),
        "vehicles_in_master": len(master),
        "plates_without_master": sorted(master.unmatched_plates),
        "distance": {
            "fetched": len(documents),
            # รถที่วิ่งจริงในวันนั้น — ใช้ดูคร่าวๆ ว่าดึงข้อมูลมาได้จริงไหม ไม่ใช่แค่แถวเปล่า
            "with_distance": sum(1 for d in documents if d.get("distance_km")),
            "total_km": round(sum(d.get("distance_km") or 0 for d in documents), 3),
            "sample": documents[0] if documents else None,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="CARTRACK Fleet API (fleetapi-th.cartrack.com) daily distance → MongoDB"
    )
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
        settings.require_cartrack()
        if args.start or args.end:
            if not (args.start and args.end):
                parser.error("--start and --end must be used together")
            payload = {"results": [r.as_dict() for r in ingest_cartrack_range(args.start, args.end)]}
        elif args.dry_run:
            payload = _dry_run(parse_date(args.date))
        else:
            payload = ingest_cartrack_day(args.date).as_dict()
    except Exception as exc:
        log.exception("Daily CARTRACK ingest failed: %s", exc)
        # --dry-run ไม่แตะข้อมูลจริง จึงไม่ควรทิ้งร่องรอยใน etl_log
        if not args.dry_run:
            log_job_failure("cartrack", args.start or args.date, exc)
        return 1

    print(json.dumps(payload, indent=2, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
