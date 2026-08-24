"""ตรวจความพร้อมก่อนรัน ingest ของ 1 source — ให้ error บอกสาเหตุชัดแทนที่จะ exit 1 เปล่าๆ

    python -m jobs.preflight --source songdee|hino|thaitracking|dtc   (default: songdee)

ตรวจตามลำดับ (เฉพาะ secrets/API ของ source ที่ระบุ — แต่ละ workflow เรียกด้วย --source
ของตัวเอง จึงไม่ต้องมี secrets ของ source อื่นก็ผ่านได้):
    1. Secrets/env ครบไหม        (ใช้ settings.require_*() ของ source นั้น — fatal ถ้าไม่ครบ)
    2. ต่อ MongoDB ได้ไหม        (fatal — ทุก source เขียนลง MongoDB เดียวกัน)
    3. เรียก API / login ของ source นั้นได้จริงไหม (fatal)

รันทั้งหมดเสมอแม้ข้อก่อนหน้าจะ fail แล้ว (ไม่ fail-fast) เพื่อให้เห็นสาเหตุทุกข้อในลอกเดียว
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="replace")

from app.config import settings  # noqa: E402

FAILED: list[str] = []

_REQUIRE = {
    "songdee": settings.require,
    "hino": settings.require_hino,
    "thaitracking": settings.require_thaitracking,
    "dtc": settings.require_dtc,
}


def check_env(source: str) -> bool:
    try:
        _REQUIRE[source]()
    except RuntimeError as exc:
        FAILED.append(
            f"{exc}\n"
            "   → ตั้งที่ Settings → Secrets and variables → Actions\n"
            "     (ชื่อ secret ต้องตรงตัวพิมพ์ใหญ่-เล็ก และ repo ต้องไม่ใช่ fork)"
        )
        print("[1/3] env         FAIL — secret ไม่ครบ")
        return False
    print(f"[1/3] env         OK   (source={source}, MONGO_DB={settings.MONGO_DB}, TZ={settings.TIMEZONE})")
    return True


def check_mongo() -> bool:
    from app.mongodb import get_db, ping

    try:
        ping()
    except Exception as exc:
        FAILED.append(
            f"ต่อ MongoDB ไม่ได้: {type(exc).__name__}: {exc}\n"
            "   → สาเหตุที่พบบ่อยบน GitHub Actions คือฝั่ง DB ปิด IP ไว้\n"
            "     DigitalOcean: Databases → Settings → Trusted Sources\n"
            "     MongoDB Atlas: Network Access → IP Access List\n"
            "     IP ของ GitHub runner เปลี่ยนทุกครั้ง ต้องเปิดกว้างหรือใช้ self-hosted runner"
        )
        print("[2/3] mongodb     FAIL — ต่อไม่ได้")
        return False
    print(f"[2/3] mongodb     OK   (db={get_db().name})")
    return True


def check_songdee() -> bool:
    from app.services.songdee import SongdeeClient

    try:
        token = SongdeeClient().get_token()
    except Exception as exc:
        FAILED.append(
            f"ขอ token จาก SONGDEE ไม่ได้: {type(exc).__name__}: {exc}\n"
            "   → ตรวจ SONGDEE_USERNAME / SONGDEE_PASSWORD\n"
            "     หรือฝั่ง vehtec.ai อาจล่ม/บล็อก IP ต่างประเทศของ runner"
        )
        print("[3/3] songdee api FAIL — ขอ token ไม่ได้")
        return False
    print(f"[3/3] songdee api OK   (token {token[:6]}…)")
    return True


def check_hino() -> bool:
    from app.services.hino import HinoClient

    try:
        user_id = HinoClient().login()
    except Exception as exc:
        FAILED.append(
            f"login เข้า HINO CONNECT ไม่ได้: {type(exc).__name__}: {exc}\n"
            "   → ตรวจ HINO_USERNAME / HINO_PASSWORD"
        )
        print("[3/3] hino api    FAIL — login ไม่ได้")
        return False
    print(f"[3/3] hino api    OK   (user_id={user_id})")
    return True


def check_thaitracking() -> bool:
    from app.services.thaitracking import ThaiTrackingClient

    try:
        with ThaiTrackingClient():
            pass  # __enter__ ทำ login จริงให้แล้ว — ไม่ raise ถือว่าผ่าน
    except Exception as exc:
        FAILED.append(
            f"login เข้า THAI TRACKING ไม่ได้: {type(exc).__name__}: {exc}\n"
            "   → ตรวจ THAITRACKING_USERNAME / THAITRACKING_PASSWORD\n"
            "     หรือยังไม่ได้ติดตั้ง Chromium บน runner (step 'playwright install')"
        )
        print("[3/3] thaitracking FAIL — login/เปิด browser ไม่ได้")
        return False
    print("[3/3] thaitracking OK   (login สำเร็จ)")
    return True


def check_dtc() -> bool:
    from app.services.dtc import DtcClient

    try:
        vehicles = DtcClient().get_vehicle_master()
    except Exception as exc:
        FAILED.append(
            f"เรียก DTC getVehicleMaster ไม่ได้: {type(exc).__name__}: {exc}\n"
            "   → ตรวจ DTC_API_TOKEN_KEY"
        )
        print("[3/3] dtc api     FAIL — getVehicleMaster ไม่ได้")
        return False
    print(f"[3/3] dtc api     OK   ({len(vehicles)} vehicles)")
    return True


_SOURCE_CHECK = {
    "songdee": check_songdee,
    "hino": check_hino,
    "thaitracking": check_thaitracking,
    "dtc": check_dtc,
}


def main() -> int:
    parser = argparse.ArgumentParser(description="Preflight check ก่อนรัน ingest ของ 1 source")
    parser.add_argument(
        "--source",
        choices=sorted(_SOURCE_CHECK),
        default="songdee",
        help="source ที่จะเช็ค (default: songdee)",
    )
    args = parser.parse_args()

    print(f"=== Preflight check: {args.source} ===")
    if check_env(args.source):
        check_mongo()
        _SOURCE_CHECK[args.source]()

    if FAILED:
        print("\n=== ไม่ผ่าน ===")
        for i, reason in enumerate(FAILED, 1):
            print(f"{i}. {reason}")
        return 1

    print("\nพร้อมรัน ingest")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
