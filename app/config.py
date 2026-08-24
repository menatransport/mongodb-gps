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

    # --- SONGDEE GPS API ---
    SONGDEE_BASE_URL: str = os.getenv(
        "SONGDEE_BASE_URL", "http://www.vehtec.ai/api/VTService.svc"
    )
    SONGDEE_USERNAME: str = os.getenv("SONGDEE_USERNAME", "")
    SONGDEE_PASSWORD: str = os.getenv("SONGDEE_PASSWORD", "")
    SONGDEE_TIMEOUT: int = int(os.getenv("SONGDEE_TIMEOUT", "180"))
    SONGDEE_RETRIES: int = int(os.getenv("SONGDEE_RETRIES", "3"))

    # --- Domain ---
    TIMEZONE: str = os.getenv("TIMEZONE", "Asia/Bangkok")
    PLATE_PREFIX: str = os.getenv("PLATE_PREFIX", "สบ.")

    def require(self) -> None:
        missing = [
            name
            for name in ("MONGO_URI", "SONGDEE_USERNAME", "SONGDEE_PASSWORD")
            if not getattr(self, name)
        ]
        if missing:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing)}"
            )


settings = Settings()
