"""THAI TRACKING (tttwli.com) — daily activity summary report scraper.

There is no REST API for this report. "รายงานสรุปกิจกรรมประจำวัน" is computed
**client-side** in the browser from a raw GPS-ping stream delivered over a
socket.io connection (confirmed by reading ``Reports/reports.js`` live off
the site — see ``reports.loadData``): for each vehicle the page opens a
socket.io channel to ``<host>:8082``, emits ``getData`` with
``{cus_id, d1, d2, sim}``, receives every raw ping for that vehicle/day, and
runs a fairly involved state machine over ping-to-ping ``status`` transitions
to derive work/idle/parked/overspeed durations, distance and average speed.

Reimplementing that aggregation in Python would risk silently diverging from
what a human sees logging in by hand. Instead this client drives the real
page with Playwright (headless Chromium) and reads back the finished
DataTable — same numbers as the website, no guessing at the algorithm.

Login fields/flow and the report panel's DOM hooks (``#reports_date``,
``#reports_carset``, ``reports.begin()``/``reports.loadData()``) were
confirmed by inspecting the live site and its JS source.
"""

import logging
from datetime import date, datetime, timezone

from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
from playwright.sync_api import sync_playwright

from app.config import settings
from app.services.vehicle_master import MASTER_FIELDS, VehicleMasterLookup
from app.utils.dates import date_key, month_key, to_bson_datetime
from app.utils.plate import is_normalized, normalize_plate

log = logging.getLogger(__name__)

SOURCE = "thaitracking"

# ลำดับคอลัมน์จริงของตาราง #reports_table (ยืนยันจาก reports/report.html + reports.js)
_COLUMN_COUNT = 14


class ThaiTrackingError(RuntimeError):
    """Raised when login fails or a report doesn't finish loading in time."""


def _hhmmss_to_seconds(text: str | None) -> int:
    if not text or text == "-":
        return 0
    parts = text.split(":")
    if len(parts) != 3:
        return 0
    try:
        h, m, s = (int(p) for p in parts)
    except ValueError:
        return 0
    return h * 3600 + m * 60 + s


def _to_float(text: str | None) -> float:
    if text is None or text in ("", "-"):
        return 0.0
    try:
        return float(text)
    except ValueError:
        return 0.0


def _to_int(text: str | None) -> int:
    if text is None or text in ("", "-"):
        return 0
    try:
        return int(float(text))
    except ValueError:
        return 0


def _text_or_none(text: str | None) -> str | None:
    if text is None:
        return None
    text = text.strip()
    return text if text and text != "-" else None


def _parse_report_datetime(text: str | None) -> datetime | None:
    """เวลาเริ่มงาน/เวลาจบงาน ถูก format ฝั่ง browser ด้วย ``dateFormat(..., 'UTC:...')``

    คือ format ค่า ``gps_datetime`` (ISO UTC จาก GPS ping) ด้วย UTC getters ตรงๆ —
    ตัวเลขที่เห็นบนเว็บจึงเป็นเวลา UTC ล้วนๆ (ไม่ใช่เวลาไทย) ต้อง parse เป็น UTC ให้ตรงกับต้นทาง
    """
    text = _text_or_none(text)
    if not text:
        return None
    try:
        naive = datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None
    return naive.replace(tzinfo=timezone.utc)


class ThaiTrackingClient:
    """Drives tttwli.com with a headless browser and scrapes the finished report table.

    Usage::

        with ThaiTrackingClient() as client:
            rows = client.get_daily_report(day)   # 1 call per calendar day
    """

    def __init__(
        self,
        base_url: str | None = None,
        username: str | None = None,
        password: str | None = None,
        timeout: int | None = None,
        headless: bool = True,
    ) -> None:
        self.base_url = (base_url or settings.THAITRACKING_BASE_URL).rstrip("/")
        self.username = username or settings.THAITRACKING_USERNAME
        self.password = password or settings.THAITRACKING_PASSWORD
        self.timeout_ms = (timeout or settings.THAITRACKING_TIMEOUT) * 1000
        self.headless = headless
        self._pw = None
        self._browser = None
        self._context = None
        self._page = None

    def __enter__(self) -> "ThaiTrackingClient":
        self._pw = sync_playwright().start()
        self._browser = self._pw.chromium.launch(headless=self.headless)
        # ต้องตรึง timezone เป็น Asia/Bangkok เพราะ reports.loadData() คำนวณขอบเขต d1/d2
        # ของ "วันนั้น" จาก local time ของ browser เอง (new Date().setHours(0/23,...))
        self._context = self._browser.new_context(timezone_id="Asia/Bangkok")
        self._page = self._context.new_page()
        self._page.set_default_timeout(self.timeout_ms)
        self._login()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        try:
            if self._browser:
                self._browser.close()
        finally:
            if self._pw:
                self._pw.stop()

    # ------------------------------------------------------------------ login
    def _login(self) -> None:
        page = self._page
        page.goto(f"{self.base_url}/login.html", wait_until="load")
        page.fill("#txtUSER", self.username)
        page.fill("#txtPASS", self.password)
        page.click(".btn-success")
        try:
            page.wait_for_url("**/home", timeout=self.timeout_ms)
        except PlaywrightTimeoutError as exc:
            err = page.locator("#txt_err").inner_text().strip()
            raise ThaiTrackingError(
                f"THAI TRACKING login failed: {err or 'no redirect to /home'}"
            ) from exc

    # --------------------------------------------------------------- report
    def get_daily_report(self, day: date) -> list[dict]:
        """Fetch one calendar day's daily-activity-summary rows for every vehicle."""
        try:
            return self._load_report(day)
        except (PlaywrightTimeoutError, ThaiTrackingError) as exc:
            log.warning("THAI TRACKING report for %s failed once (%s) — retrying", date_key(day), exc)
            return self._load_report(day)

    def _load_report(self, day: date) -> list[dict]:
        page = self._page

        # reports.begin() ล้าง panel เก่า (ถ้ามี) แล้วโหลด Reports/home.html ใหม่ทุกครั้ง —
        # เรียกทุกรอบเพื่อให้ state (วันที่/checkbox) สะอาดเสมอ ไม่พึ่ง panel เดิมค้างจากวันก่อน
        page.evaluate("reports.begin()")
        page.wait_for_selector("#reports_carset input[type=checkbox]", timeout=self.timeout_ms)

        page.evaluate(
            "(d) => { document.getElementById('reports_date').value = d; }", date_key(day)
        )

        vehicle_count = page.evaluate(
            """
            () => {
                const boxes = document.querySelectorAll('#reports_carset input[type=checkbox]');
                boxes.forEach((b) => { b.checked = true; });
                return boxes.length;
            }
            """
        )
        if not vehicle_count:
            raise ThaiTrackingError("no vehicles found under group 'ทั้งหมด'")

        page.evaluate("reports.loadData()")

        # loadData() ยิง getData() ทีละคันแล้ว .row.add().draw() เข้า #reports_table ทุกครั้งที่
        # คันหนึ่งเสร็จ (ทั้งกรณีมีข้อมูลและกรณี data==0) จึงรอจน "จำนวนแถว == จำนวนรถที่เลือก"
        # แทนการรอให้ #reports_progressbar หายไป — เพราะ div นั้นถูกแทรกเข้า DOM แบบ async
        # (ผ่าน jQuery .load()) ตรวจสอบทันทีหลัง loadData() อาจไปเจอว่ามันยังไม่มีอยู่เลย
        # (race condition — "ไม่มี element" ตีความผิดเป็น "เสร็จแล้ว" ได้)
        try:
            page.wait_for_function(
                """
                (expected) => {
                    const body = document.querySelector('#reports_table tbody');
                    return !!body && body.querySelectorAll('tr').length >= expected;
                }
                """,
                arg=vehicle_count,
                timeout=self.timeout_ms,
            )
        except PlaywrightTimeoutError as exc:
            raise ThaiTrackingError(
                f"report for {date_key(day)} did not finish within {self.timeout_ms}ms"
            ) from exc

        raw_rows = page.evaluate(
            """
            () => Array.from(document.querySelectorAll('#reports_table tbody tr')).map(
                (tr) => Array.from(tr.querySelectorAll('td')).map((td) => td.textContent.trim())
            )
            """
        )

        rows = []
        for cells in raw_rows:
            if len(cells) != _COLUMN_COUNT:
                log.warning("THAI TRACKING row with unexpected column count: %r", cells)
                continue
            rows.append(
                {
                    "plate": cells[1],
                    "driver1": cells[2],
                    "driver2": cells[3],
                    "start_time": cells[4],
                    "end_time": cells[5],
                    "work_duration": cells[6],
                    "idle_duration": cells[7],
                    "parked_duration": cells[8],
                    "distance_km": cells[9],
                    "overspeed_duration": cells[10],
                    "overspeed_count": cells[11],
                    "speed_avg_kmh": cells[12],
                    "remark": cells[13],
                }
            )
        return rows


# --------------------------------------------------------------------- mapping
# ลำดับฟิลด์ในทุก document จัดกลุ่มตามชนิดข้อมูล: text → number → date
# (ingest จะเขียนทับทั้ง document ทุกครั้ง ลำดับนี้จึงคงอยู่จริงใน MongoDB — เหมือน songdee.py/hino.py)


def _text_fields(record: dict, day: date, master: VehicleMasterLookup | None = None) -> dict:
    plate = normalize_plate(record.get("plate"))
    vehicle = master.get(plate) if master else {f: None for f in MASTER_FIELDS}
    return {
        "vehicle_no": plate,
        "branch": vehicle["branch"],
        "brand": vehicle["brand"],
        "fleet": vehicle["fleet"],
        "plant": vehicle["plant"],
        "driver_name": _text_or_none(record.get("driver1")),
        "driver_name_2": _text_or_none(record.get("driver2")),
        "remark": _text_or_none(record.get("remark")),
        "date_key": date_key(day),
        "etl_months": month_key(day),
        "source": SOURCE,
        # ใช้ภายในตอน ingest เพื่อนับทะเบียนที่แปลงไม่สำเร็จ — ถูก pop ทิ้งก่อนเขียนลง DB
        "plate_normalized": is_normalized(plate),
    }


def map_drivinglog(record: dict, day: date, master: VehicleMasterLookup | None = None) -> dict:
    """Raw scraped report row -> ``drivinglog_thaitracking`` document."""
    document = _text_fields(record, day, master)
    # --- number ---
    document.update(
        {
            "work_duration_seconds": _hhmmss_to_seconds(record.get("work_duration")),
            "idle_duration_seconds": _hhmmss_to_seconds(record.get("idle_duration")),
            "parked_duration_seconds": _hhmmss_to_seconds(record.get("parked_duration")),
            "distance_km": _to_float(record.get("distance_km")),
            "overspeed_duration_seconds": _hhmmss_to_seconds(record.get("overspeed_duration")),
            "overspeed_count": _to_int(record.get("overspeed_count")),
            "speed_avg_kmh": _to_float(record.get("speed_avg_kmh")),
        }
    )
    # --- date ---
    document.update(
        {
            # เวลาเริ่ม/จบงานจริงของวันนั้น (UTC) — ``None`` เมื่อไม่มีข้อมูลวิ่งเลย ("-" บนเว็บ)
            "start_time": _parse_report_datetime(record.get("start_time")),
            "end_time": _parse_report_datetime(record.get("end_time")),
            "date": to_bson_datetime(day),
        }
    )
    return document
