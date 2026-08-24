"""Configuration loaded from environment (.env local → ../.env fallback)."""

import os
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent

# Local .env wins; the shared FastAPI/.env (one level up) supplies MONGO_URI.
load_dotenv(BASE_DIR / ".env")
load_dotenv(BASE_DIR.parent / ".env")


class Settings:
    # --- MongoDB ---
    MONGO_URI: str = os.getenv("MONGO_URI", "")
    MONGO_DB: str = os.getenv("MONGO_DB", "gps")
    COLLECTION_VIOLATION: str = os.getenv("COLLECTION_VIOLATION", "violation_songdee")
    COLLECTION_DISTANCE: str = os.getenv("COLLECTION_DISTANCE", "distance_songdee")
    COLLECTION_DRIVINGLOG_HINO: str = os.getenv(
        "COLLECTION_DRIVINGLOG_HINO", "drivinglog_hino"
    )
    COLLECTION_DRIVINGLOG_DTC: str = os.getenv(
        "COLLECTION_DRIVINGLOG_DTC", "drivinglog_dtc"
    )
    # log ผลการ ingest รายวันของทุก source (success/error) — append-only, ดู app/services/ingest.py
    COLLECTION_ETL_LOG: str = os.getenv("COLLECTION_ETL_LOG", "etl_log")

    # --- SONGDEE GPS API ---
    SONGDEE_BASE_URL: str = os.getenv(
        "SONGDEE_BASE_URL", "http://www.vehtec.ai/api/VTService.svc"
    )
    SONGDEE_USERNAME: str = os.getenv("SONGDEE_USERNAME", "")
    SONGDEE_PASSWORD: str = os.getenv("SONGDEE_PASSWORD", "")
    SONGDEE_TIMEOUT: int = int(os.getenv("SONGDEE_TIMEOUT", "180"))
    SONGDEE_RETRIES: int = int(os.getenv("SONGDEE_RETRIES", "3"))

    # --- HINO CONNECT API (onelink-iot.com) ---
    # Login/fleet-list ใช้โดเมนหนึ่ง ส่วน report endpoint ใช้อีกโดเมนหนึ่ง (มี "2" ต่อท้าย)
    HINO_LOGIN_BASE_URL: str = os.getenv(
        "HINO_LOGIN_BASE_URL", "https://api-center.onelink-iot.com/prod"
    )
    HINO_REPORT_BASE_URL: str = os.getenv(
        "HINO_REPORT_BASE_URL", "https://api-center2.onelink-iot.com/prod"
    )
    HINO_USERNAME: str = os.getenv("HINO_USERNAME", "")
    HINO_PASSWORD: str = os.getenv("HINO_PASSWORD", "")
    HINO_TIMEOUT: int = int(os.getenv("HINO_TIMEOUT", "180"))
    HINO_RETRIES: int = int(os.getenv("HINO_RETRIES", "3"))

    # --- DTC (gps.dtc.co.th) ---
    # getSummaryTripReport = "3.7 การให้บริการข้อมูลรายงานสรุปข้อมูลการเดินทาง" ใน SRS ของผู้ให้บริการ
    DTC_BASE_URL: str = os.getenv("DTC_BASE_URL", "https://gps.dtc.co.th:8099")
    DTC_API_TOKEN_KEY: str = os.getenv("DTC_API_TOKEN_KEY", "")
    DTC_TIMEOUT: int = int(os.getenv("DTC_TIMEOUT", "60"))
    DTC_RETRIES: int = int(os.getenv("DTC_RETRIES", "3"))

    # --- THAI TRACKING (tttwli.com) ---
    # ไม่มี REST API ให้เรียกตรงๆ — รายงานสรุปกิจกรรมประจำวันคำนวณฝั่ง browser จาก raw GPS ping
    # ผ่าน socket.io (ดู app/services/thaitracking.py) จึงต้องขับหน้าเว็บจริงด้วย headless browser
    THAITRACKING_BASE_URL: str = os.getenv("THAITRACKING_BASE_URL", "https://tttwli.com")
    THAITRACKING_USERNAME: str = os.getenv("THAITRACKING_USERNAME", "")
    THAITRACKING_PASSWORD: str = os.getenv("THAITRACKING_PASSWORD", "")
    # หน่วยวินาที — รายงานทั้งฟลีทคำนวณทีละคันจากฝั่ง server จึงให้เวลามากกว่า HTTP client ทั่วไป
    THAITRACKING_TIMEOUT: int = int(os.getenv("THAITRACKING_TIMEOUT", "300"))
    COLLECTION_DRIVINGLOG_THAITRACKING: str = os.getenv(
        "COLLECTION_DRIVINGLOG_THAITRACKING", "drivinglog_thaitracking"
    )

    # --- Domain ---
    TIMEZONE: str = os.getenv("TIMEZONE", "Asia/Bangkok")
    PLATE_PREFIX: str = os.getenv("PLATE_PREFIX", "สบ.")

    def require(self) -> None:
        """SONGDEE + Mongo — used by jobs/daily_gps.py.

        Deliberately does NOT include HINO_*: the existing GitHub Actions
        workflow (gps_daily.yml) only sets SONGDEE/Mongo secrets, and Hino
        scheduling hasn't been wired up yet. See require_hino() below.
        """
        missing = [
            name
            for name in ("MONGO_URI", "SONGDEE_USERNAME", "SONGDEE_PASSWORD")
            if not getattr(self, name)
        ]
        if missing:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing)}"
            )

    def require_hino(self) -> None:
        """Mongo + HINO CONNECT — used by jobs/daily_hino.py.

        Kept separate from require() so the SONGDEE CI job never fails on
        missing Hino secrets.
        """
        missing = [
            name
            for name in ("MONGO_URI", "HINO_USERNAME", "HINO_PASSWORD")
            if not getattr(self, name)
        ]
        if missing:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing)}"
            )

    def require_thaitracking(self) -> None:
        """Mongo + THAI TRACKING — used by jobs/daily_thaitracking.py."""
        missing = [
            name
            for name in ("MONGO_URI", "THAITRACKING_USERNAME", "THAITRACKING_PASSWORD")
            if not getattr(self, name)
        ]
        if missing:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing)}"
            )

    def require_dtc(self) -> None:
        """Mongo + DTC — used by jobs/daily_dtc.py."""
        missing = [
            name
            for name in ("MONGO_URI", "DTC_API_TOKEN_KEY")
            if not getattr(self, name)
        ]
        if missing:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing)}"
            )


settings = Settings()
