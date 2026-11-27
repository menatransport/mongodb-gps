"""Vehicle plate normalisation.

SONGDEE returns plates as bare digits, sometimes with a customer suffix:
    "73-3483"                 -> "สบ.73-3483"
    "71-1191(Menatransport)"  -> "สบ.71-1191"
    "สบ.71-0043"              -> "สบ.71-0043"   (already normalised)

Target format is ``สบ.xx-xxxx`` where every ``x`` is a digit.
"""

import re

from app.config import settings

# Two digits, separator, four digits — tolerant of spaces and other dashes.
_PLATE_RE = re.compile(r"(\d{2})\s*[-–—]\s*(\d{4})")

# ทะเบียนตัวอักษร (รถสำนักงาน/รถเช่า) — แต่ละเจ้าเขียนไม่เหมือนกัน: terminus "กว4506",
# master "กว 4506", thaitracking "กว-4506" → รวมเป็น "กว-4506" แบบเดียว ไม่อย่างนั้น
# รถคันเดียวแตกเป็นหลายแถว และจับคู่ master ไม่เจอ (fleet/สาขา ว่าง)
_LETTER_PLATE_RE = re.compile(r"(\d?[ก-ฮ]{1,2})\s*[-–—]?\s*(\d{1,4})")


def canonical_letter_plate(text: str) -> str | None:
    """``"กว4506"`` / ``"กว 4506"`` → ``"กว-4506"``; ``None`` ถ้าไม่ใช่ทะเบียนตัวอักษร."""
    match = _LETTER_PLATE_RE.fullmatch(text.strip())
    return f"{match.group(1)}-{match.group(2)}" if match else None


def normalize_plate(raw: str | None) -> str | None:
    """Return ``สบ.xx-xxxx``; ``None`` when the input holds no usable plate.

    Unrecognised-but-non-empty input is returned trimmed rather than dropped,
    so unexpected plate shapes stay visible in the data instead of vanishing.
    """
    if not raw:
        return None

    text = str(raw).strip()
    if not text:
        return None

    # Drop trailing customer/branch annotations: "71-1191(Menatransport)".
    text = re.sub(r"\s*\([^)]*\)\s*$", "", text).strip()

    match = _PLATE_RE.search(text)
    if not match:
        return canonical_letter_plate(text) or text

    return f"{settings.PLATE_PREFIX}{match.group(1)}-{match.group(2)}"


def is_normalized(plate: str | None) -> bool:
    """True when ``plate`` already matches the ``สบ.xx-xxxx`` target format."""
    if not plate:
        return False
    return bool(
        re.fullmatch(rf"{re.escape(settings.PLATE_PREFIX)}\d{{2}}-\d{{4}}", plate)
    )
