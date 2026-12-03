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

    # --- BESTTECH (bestgeosystem.com — รถโม่ปูน/คอนกรีต) ---
    # ยืนยันจากการยิงจริง: auth ส่งเป็น header "Authorization: Bearer <key>" (ไม่ใช่ header "apikey"
    # ตรงๆ ตามที่คอมเมนต์เดิมในไฟล์ jobs/daily_besttech.py บอกไว้ — ลองแล้วได้ error.TokenNotFound)
    BESTTECH_BASE_URL: str = os.getenv(
        "BESTTECH_BASE_URL", "https://besttransportservice.bestgeosystem.com/apiservices"
    )
    BESTTECH_API_KEY: str = os.getenv("BESTTECH_API", "")
    BESTTECH_TIMEOUT: int = int(os.getenv("BESTTECH_TIMEOUT", "180"))
    BESTTECH_RETRIES: int = int(os.getenv("BESTTECH_RETRIES", "5"))
    # โควตา retry เฉพาะเคส error.TooManyRequests — แยกจาก BESTTECH_RETRIES เพราะต้นทางต้องใช้
    # เวลาราว 30-45 วินาทีกว่าจะรับคำขอถัดไป (ดู BesttechClient._post)
    BESTTECH_RATE_LIMIT_RETRIES: int = int(os.getenv("BESTTECH_RATE_LIMIT_RETRIES", "10"))
    # เพดานเวลารวมต่อ 1 call (รวม retry ทุกรอบ) — ต้องจบก่อน timeout-minutes: 30 ของ CI
    # ไม่อย่างนั้น runner ถูก kill กลางทางแล้วไม่เหลือร่องรอยใน etl_log (ต.ค. หายไป 17 วันแบบนี้)
    BESTTECH_MAX_SECONDS: int = int(os.getenv("BESTTECH_MAX_SECONDS", "600"))
    # concrete_vehicle_daily / concrete_do ใช้เวลาราว 340 วินาทีต่อวัน (ยืนยัน 2026-12-02) — ถ้าตัด
    # ก่อนต้นทางตอบ request จะค้างอยู่ฝั่งนั้นและล็อก key ทั้งหมดด้วย error.TooManyRequests
    BESTTECH_SLOW_TIMEOUT: int = int(os.getenv("BESTTECH_SLOW_TIMEOUT", "900"))
    # หน่วงระหว่าง /history แต่ละคัน (วินาที) — เว้น 10 วินาทีผ่านทุกครั้ง, 5 วินาทีเริ่มโดน TooManyRequests
    BESTTECH_HISTORY_PAUSE: float = float(os.getenv("BESTTECH_HISTORY_PAUSE", "10"))
    # 0 = ข้าม concrete_do (เช่นตอน backfill ระยะทางอย่างเดียว — endpoint นี้ใช้หลายนาทีต่อวัน)
    BESTTECH_FETCH_DO: bool = os.getenv("BESTTECH_FETCH_DO", "1") != "0"
    COLLECTION_DRIVINGLOG_BESTTECH: str = os.getenv(
        "COLLECTION_DRIVINGLOG_BESTTECH", "drivinglog_besttech"
    )
    # ใบส่งคอนกรีตแต่ละใบ (concrete_do) — คนละโครงสร้างกับ drivinglog รายวัน จึงแยกคนละ collection
    COLLECTION_DO_BESTTECH: str = os.getenv("COLLECTION_DO_BESTTECH", "do_besttech")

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

    # --- NOSTRA (nostra.currentLocation — snapshot รายวันจาก DB อื่นใน cluster เดียวกัน) ---
    # ไม่ใช่ REST API ภายนอก — อ่านตรงจาก MongoDB db "nostra" (คนละ db กับ "gps" แต่อยู่
    # cluster เดียวกับ MONGO_URI) ดู app/services/nostra.py สำหรับที่มาของ mileage/snapshot_time
    NOSTRA_DB: str = os.getenv("NOSTRA_DB", "nostra")
    NOSTRA_COLLECTION: str = os.getenv("NOSTRA_COLLECTION", "currentLocation")
    COLLECTION_DRIVINGLOG_NOSTRA: str = os.getenv(
        "COLLECTION_DRIVINGLOG_NOSTRA", "drivinglog_nostra"
    )

    # --- TERMINUS (be-analytics.onrender.com) ---
    # ตัวแปร env ชื่อ "API_TOKEN" ตรงๆ (ไม่ใช่ TERMINUS_API_TOKEN) — ตั้งใจของ Bew เอง
    # เหมือนกับ BESTTECH_API_KEY ที่อ่านจาก env "BESTTECH_API" ด้านบน (attr ชื่อหนึ่ง env อีกชื่อหนึ่ง
    # เป็นรูปแบบที่มีอยู่แล้วในไฟล์นี้)
    TERMINUS_BASE_URL: str = os.getenv("TERMINUS_BASE_URL", "https://be-analytics.onrender.com")
    TERMINUS_API_TOKEN: str = os.getenv("API_TOKEN", "")
    TERMINUS_TIMEOUT: int = int(os.getenv("TERMINUS_TIMEOUT", "60"))
    TERMINUS_RETRIES: int = int(os.getenv("TERMINUS_RETRIES", "3"))
    COLLECTION_DISTANCE_TERMINUS: str = os.getenv(
        "COLLECTION_DISTANCE_TERMINUS", "distance_terminus"
    )

    # --- CARTRACK FLEET API (fleetapi-th.cartrack.com) ---
    # OpenAPI: https://developer.cartrack.com/openapi/openapi.yaml (v1.26.0824.1)
    # Auth: HTTP Basic — "API key" ที่ Cartrack ให้มาคือตัว *password* ของ basic auth เอง
    # ไม่ใช่ header แยก (ทั้ง spec มี securityScheme เดียวคือ BasicAuth) สร้างได้จาก
    # Fleetweb → Settings → API Settings → Generate User Credentials
    # ตั้งชื่อ env ว่า CARTRACK_API_KEY ให้ตรงกับที่หน้าเว็บเรียก แต่ใช้เป็น password ตอนยิงจริง
    # ประเทศไทยมี base URL ของตัวเอง — spec ระบุ server แยกรายประเทศ ห้ามใช้ของประเทศอื่น
    CARTRACK_BASE_URL: str = os.getenv(
        "CARTRACK_BASE_URL", "https://fleetapi-th.cartrack.com/rest"
    )
    CARTRACK_USERNAME: str = os.getenv("CARTRACK_USERNAME", "")
    CARTRACK_API_KEY: str = os.getenv("CARTRACK_API_KEY", "")
    CARTRACK_TIMEOUT: int = int(os.getenv("CARTRACK_TIMEOUT", "60"))
    CARTRACK_RETRIES: int = int(os.getenv("CARTRACK_RETRIES", "3"))
    # /vehicles และ /trips เป็น paginated — default limit ของ API คือ 10 ซึ่งน้อยเกินไป
    CARTRACK_PAGE_SIZE: int = int(os.getenv("CARTRACK_PAGE_SIZE", "200"))
    # ระยะทางรายวันต้องยิง /vehicles/{registration}/odometer ทีละคัน — หน่วงเล็กน้อยระหว่างคัน
    # กัน rate limit ฝั่ง Cartrack (หน่วยวินาที, 0 = ไม่หน่วง)
    CARTRACK_THROTTLE_SECONDS: float = float(os.getenv("CARTRACK_THROTTLE_SECONDS", "0.2"))
    COLLECTION_DISTANCE_CARTRACK: str = os.getenv(
        "COLLECTION_DISTANCE_CARTRACK", "distance_cartrack"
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

    def require_nostra(self) -> None:
        """Mongo only — used by jobs/daily_nostra.py (อ่านจาก db nostra ใน cluster เดียวกัน)."""
        missing = [name for name in ("MONGO_URI",) if not getattr(self, name)]
        if missing:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing)}"
            )

    def require_besttech(self) -> None:
        """Mongo + BESTTECH — used by jobs/daily_besttech.py."""
        missing = [
            name
            for name in ("MONGO_URI", "BESTTECH_API_KEY")
            if not getattr(self, name)
        ]
        if missing:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing)}"
            )

    def require_terminus(self) -> None:
        """Mongo + TERMINUS — used by jobs/daily_terminus.py."""
        missing = [
            name
            for name in ("MONGO_URI", "TERMINUS_API_TOKEN")
            if not getattr(self, name)
        ]
        if missing:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing)}"
            )


    def require_cartrack(self) -> None:
        """Mongo + CARTRACK — used by jobs/daily_cartrack.py."""
        missing = [
            name
            for name in ("MONGO_URI", "CARTRACK_USERNAME", "CARTRACK_API_KEY")
            if not getattr(self, name)
        ]
        if missing:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing)}"
            )


settings = Settings()
