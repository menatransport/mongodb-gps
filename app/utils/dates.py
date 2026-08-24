"""Date helpers — everything is anchored to Asia/Bangkok business days."""

from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from app.config import settings

TZ = ZoneInfo(settings.TIMEZONE)


def today_local() -> date:
    """Current calendar date in the configured timezone."""
    return datetime.now(TZ).date()


def yesterday_local() -> date:
    return today_local() - timedelta(days=1)


def parse_date(value: str | date | None) -> date:
    """Accept ``YYYY-MM-DD`` / ``DD/MM/YYYY`` / ``date``; default to yesterday."""
    if value is None:
        return yesterday_local()
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()

    text = str(value).strip()
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"Unrecognised date format: {value!r}")


def date_key(day: date) -> str:
    """Stable string key used for idempotent upserts: ``2026-08-23``."""
    return day.isoformat()


def month_key(day: date) -> str:
    """Month bucket used for monthly reports: ``2026-08``."""
    return f"{day.year:04d}-{day.month:02d}"


def to_bson_datetime(day: date) -> datetime:
    """Midnight UTC of the given calendar day — safe for BSON range queries."""
    return datetime(day.year, day.month, day.day, tzinfo=timezone.utc)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)
