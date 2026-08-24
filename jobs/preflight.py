"""ตรวจความพร้อมก่อนรัน ingest — ให้ error บอกสาเหตุชัดแทนที่จะ exit 1 เปล่าๆ

ตรวจ 3 อย่างตามลำดับ:
    1. Secrets/env ครบไหม
    2. ต่อ MongoDB ได้ไหม   (สาเหตุที่พบบ่อยบน CI = IP allowlist ปิดอยู่)
    3. ขอ token จาก SONGDEE ได้ไหม

    python -m jobs.preflight
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="replace")

from app.config import settings  # noqa: E402

FAILED: list[str] = []


def check_env() -> bool:
    missing = [
        name
        for name in ("MONGO_URI", "SONGDEE_USERNAME", "SONGDEE_PASSWORD")
        if not getattr(settings, name)
    ]
    if missing:
        FAILED.append(
            "ไม่พบค่า: " + ", ".join(missing) + "\n"
            "   → ตั้งที่ Settings → Secrets and variables → Actions\n"
            "     (ชื่อ secret ต้องตรงตัวพิมพ์ใหญ่-เล็ก และ repo ต้องไม่ใช่ fork)"
        )
        print("[1/3] env         FAIL — secret ไม่ครบ")
        return False
    print(f"[1/3] env         OK   (MONGO_DB={settings.MONGO_DB}, TZ={settings.TIMEZONE})")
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


def main() -> int:
    print("=== Preflight check ===")
    if check_env():
        check_mongo()
        check_songdee()

    if FAILED:
        print("\n=== ไม่ผ่าน ===")
        for i, reason in enumerate(FAILED, 1):
            print(f"{i}. {reason}")
        return 1

    print("\nพร้อมรัน ingest")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
