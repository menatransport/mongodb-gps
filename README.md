# GPS Tracking — SONGDEE + HINO CONNECT + THAI TRACKING + DTC → MongoDB

ดึงข้อมูล GPS รายวันจาก 4 ผู้ให้บริการ มาแปลงเป็นรูปแบบมาตรฐาน แล้วเก็บลง MongoDB `db = gps`

| Collection | ผู้ให้บริการ | ที่มา | 1 document คือ |
|---|---|---|---|
| `violation_songdee` | SONGDEE (vehtec.ai) | `GetVehicleViolation` | รถ 1 คัน ต่อ 1 วัน |
| `distance_songdee` | SONGDEE (vehtec.ai) | `GetVehicleDistance` | รถ 1 คัน ต่อ 1 วัน |
| `drivinglog_hino` | HINO CONNECT (onelink-iot.com) | `fleet/report/driving` | รถ 1 คัน ต่อ 1 วัน |
| `drivinglog_thaitracking` | THAI TRACKING (tttwli.com) | รายงานสรุปกิจกรรมประจำวัน (scrape ผ่าน headless browser — ไม่มี REST API) | รถ 1 คัน ต่อ 1 วัน |
| `drivinglog_dtc` | DTC (gps.dtc.co.th) | `getSummaryTripReport` | รถ 1 คัน ต่อ 1 วัน |
| `etl_log` | *(internal)* | ทุกครั้งที่ ingest 1 วัน | ผลการรัน 1 รอบของ 1 source — `success`/`error` ([รายละเอียด](#etl_log--log-ผลการ-ingest-รายวัน)) |

⏰ **Schedule: ทุกวัน ~09:00 น. (Asia/Bangkok) ผ่าน GitHub Actions — แยก workflow ต่อ source**
(SONGDEE 09:00, HINO 09:05, THAI TRACKING 09:10, DTC 09:15 — เยื้องกันไม่ให้ชิงจอง runner
พร้อมกันเป๊ะ ไม่กระทบความถูกต้องเพราะทุก job ดึงข้อมูล "เมื่อวาน") — ดู [Deploy](#deploy-github-actions)

---

## Setup

```bash
cd C:\Users\Lenovo\Desktop\FastAPI\mongodb
pip install -r requirements.txt
```

Config อ่านจาก `.env` ในโฟลเดอร์นี้ก่อน แล้ว fallback ไปที่ `../.env` (ซึ่งมี `MONGO_URI` อยู่แล้ว)
ดูตัวแปรทั้งหมดได้ที่ `.env.example`

---

## การใช้งาน

### CLI (job)

```bash
python -m jobs.daily_gps                            # SONGDEE — เมื่อวาน (Asia/Bangkok)
python -m jobs.daily_gps --date 2026-08-23          # วันที่ระบุ
python -m jobs.daily_gps --start 2026-08-01 --end 2026-08-23   # backfill
python -m jobs.daily_gps --dry-run                  # ดึง+แปลง แต่ไม่เขียน DB

python -m jobs.daily_hino                            # HINO CONNECT — เมื่อวาน
python -m jobs.daily_hino --date 2026-08-23
python -m jobs.daily_hino --start 2026-08-01 --end 2026-08-23
python -m jobs.daily_hino --dry-run

python -m jobs.daily_thaitracking                    # THAI TRACKING — เมื่อวาน (ต้องมี Chromium
python -m jobs.daily_thaitracking --date 2026-08-23  # ดู "ติดตั้ง Chromium" ด้านล่าง)
python -m jobs.daily_thaitracking --start 2026-08-01 --end 2026-08-23
python -m jobs.daily_thaitracking --dry-run

python -m jobs.daily_dtc                             # DTC — เมื่อวาน
python -m jobs.daily_dtc --date 2026-08-23
python -m jobs.daily_dtc --start 2026-08-01 --end 2026-08-23   # backfill ยาวๆ ปลอดภัย (chunk เอง)
python -m jobs.daily_dtc --dry-run
```

exit code ไม่ใช่ 0 เมื่อรันพลาด — ใช้เป็นสัญญาณให้ scheduler จับ error ได้ (ทั้ง 4 source ผูก
schedule รายวันแล้ว — ดู [Deploy](#deploy-github-actions))

#### ติดตั้ง Chromium (เฉพาะ THAI TRACKING)

`app/services/thaitracking.py` ขับหน้าเว็บจริงด้วย Playwright (ไม่มี REST API ให้เรียก) —
ต้องติดตั้ง browser เพิ่มอีกขั้นหลัง `pip install`:

```bash
python -m playwright install chromium
```

(GitHub Actions ทำขั้นนี้ให้อัตโนมัติใน `gps_daily_thaitracking.yml` ด้วย `--with-deps`)

### API

```bash
uvicorn app.main:app --reload --port 8000
```

| Method | Path | ใช้ทำอะไร |
|---|---|---|
| GET | `/health` | เช็คการเชื่อมต่อ MongoDB |
| GET | `/gps/status` | ดูว่าแต่ละ collection (ทั้ง 4 source) มีข้อมูลถึงวันไหน |
| POST | `/ingest/gps?date=YYYY-MM-DD` | SONGDEE — ดึง 1 วัน (ไม่ใส่ = เมื่อวาน) |
| POST | `/ingest/gps/range?start=&end=` | SONGDEE — backfill ช่วงวันที่ |
| GET | `/gps/violations?month=&date_from=&date_to=&vehicle_no=&branch=&fleet=&plant=&brand=&limit=&skip=` | อ่านข้อมูล violation |
| GET | `/gps/distances?month=&date_from=&date_to=&vehicle_no=&branch=&fleet=&plant=&brand=&limit=&skip=` | อ่านข้อมูล distance |
| POST | `/ingest/hino?date=YYYY-MM-DD` | HINO CONNECT — ดึง 1 วัน (ไม่ใส่ = เมื่อวาน) |
| POST | `/ingest/hino/range?start=&end=` | HINO CONNECT — backfill ช่วงวันที่ |
| GET | `/hino/drivinglog?month=&date_from=&date_to=&vehicle_no=&branch=&fleet=&plant=&brand=&limit=&skip=` | อ่านข้อมูล driving log ของ HINO |
| POST | `/ingest/thaitracking?date=YYYY-MM-DD` | THAI TRACKING — ดึง 1 วัน (ไม่ใส่ = เมื่อวาน, ใช้ headless browser) |
| POST | `/ingest/thaitracking/range?start=&end=` | THAI TRACKING — backfill ช่วงวันที่ |
| GET | `/thaitracking/drivinglog?month=&date_from=&date_to=&vehicle_no=&branch=&fleet=&plant=&brand=&limit=&skip=` | อ่านข้อมูล driving log ของ THAI TRACKING |
| POST | `/ingest/dtc?date=YYYY-MM-DD` | DTC — ดึง 1 วัน (ไม่ใส่ = เมื่อวาน) |
| POST | `/ingest/dtc/range?start=&end=` | DTC — backfill ช่วงวันที่ (chunk เองตาม rate limit) |
| GET | `/dtc/drivinglog?month=&date_from=&date_to=&vehicle_no=&branch=&fleet=&plant=&brand=&limit=&skip=` | อ่านข้อมูล driving log ของ DTC |
| GET | `/etl/log?source=&status=&month=&date_from=&date_to=&limit=&skip=` | ประวัติผลการ ingest รายวัน (success/error) ทุก attempt ของทุก source |
| GET | `/etl/log/summary?days=14` | สถานะ**ล่าสุด**ของแต่ละ (source, วัน) ใน N วันล่าสุด — ไว้ทำ dashboard/alert |

- `month=2026-08` — ทางลัดดึงทั้งเดือน (ใช้ `etl_months` + index `idx_month_vehicle`)
- `branch` / `fleet` / `plant` / `brand` — กรองด้วยข้อมูลรถจาก `vehicle_master`
  เช่น `/gps/distances?month=2026-08&branch=สระบุรี`

Swagger: `http://localhost:8000/docs`

---

## รูปแบบข้อมูล (Document format)

### ทะเบียนรถ

API ส่งมาเป็นตัวเลขล้วน และบางคันมีชื่อลูกค้าต่อท้าย — ระบบแปลงให้เป็น `สบ.xx-xxxx` ทุกคัน

| จาก API | เก็บเป็น `vehicle_no` |
|---|---|
| `73-3483` | `สบ.73-3483` |
| `71-1191(Menatransport)` | `สบ.71-1191` |

ทะเบียนที่แปลงไม่สำเร็จจะไม่ถูกทิ้ง แต่จะถูกรายงานไว้ที่ `unrecognized_plates` ในผลลัพธ์ของ job

### ข้อมูลรถจาก `master_data.vehicle_master`

ทุก document จะถูก **map ข้อมูลรถด้วยทะเบียน** แล้วดึง `branch` / `brand` / `fleet` / `plant` มาแปะให้
(ทั้งสองฝั่งใช้รูปแบบทะเบียน `สบ.xx-xxxx` เหมือนกัน จึงจับคู่ได้ตรงๆ)

```
gps.distance_songdee.vehicle_no  ⟷  master_data.vehicle_master.plate
```

- โหลด `vehicle_master` เข้า memory ครั้งเดียวต่อการรัน 1 รอบ (~980 คัน) ไม่ยิง query ทีละคัน
- **รถที่ไม่มีใน `vehicle_master`** → ทั้ง 4 ฟิลด์เป็น `null` (ไม่ตัดข้อมูล GPS ทิ้ง)
  และรายชื่อทะเบียนจะแสดงที่ `plates_without_master` ในผลลัพธ์ของ job เพื่อให้ตามเพิ่มใน master ได้
- ค่าว่างและ `"-"` ใน master ถูกแปลงเป็น `null` เพื่อไม่ให้ปนกับค่าจริง
- เนื่องจาก ingest เขียนทับทั้ง document ทุกครั้ง — **แก้ข้อมูลใน `vehicle_master` แล้วรัน ingest วันนั้นซ้ำ ข้อมูลจะอัปเดตตามทันที**

หา GPS ของรถที่ยังไม่มีข้อมูล master:

```js
db.distance_songdee.distinct("vehicle_no", { branch: null })
```

### ฟิลด์ร่วมทุก collection

ฟิลด์ในทุก document เรียงตามชนิดข้อมูล **text → number → date**

| กลุ่ม | ฟิลด์ | ชนิด | ความหมาย |
|---|---|---|---|
| text | `vehicle_no` | string | ทะเบียนรูปแบบ `สบ.xx-xxxx` |
| text | `branch` | string \| null | สาขาที่รถสังกัด — จาก `vehicle_master` |
| text | `brand` | string \| null | ยี่ห้อรถ — จาก `vehicle_master` |
| text | `fleet` | string \| null | กลุ่มงาน/ฟลีท — จาก `vehicle_master` |
| text | `plant` | string \| null | โรงงาน/หน่วยงานต้นสังกัด — จาก `vehicle_master` |
| text | `date_key` | string | `"2026-08-23"` — key ที่ใช้ query/upsert |
| text | `etl_months` | string | `"2026-08"` — key สำหรับดึงข้อมูลรายเดือนแบบง่ายๆ |
| text | `source` | string | ผู้ให้บริการ GPS ต้นทาง = `"songdee"` |
| number | *(ดูตารางแต่ละ collection ด้านล่าง)* | | |
| date | `date` | datetime | เที่ยงคืน UTC ของวันนั้น ใช้ query แบบช่วงวันที่ |
| date | `updated_at` | datetime | เวลาที่เขียนทับล่าสุด |
| date | `ingested_at` | datetime | เวลาที่บันทึกครั้งแรก (ไม่เปลี่ยนเมื่อรันซ้ำ) |

> ℹ️ **ไม่เก็บ payload ดิบ (`raw`) แล้ว** — ทุกคอลัมน์จาก API ถูก map ครบในตารางด้านล่าง
> การเก็บสำเนาซ้ำจึงเปลืองพื้นที่เปล่า (ลดขนาด collection ลง ~30–40%)
>
> ℹ️ **ไม่เก็บ `username`** — SONGDEE ส่งค่าว่างมาเสมอทุก record
>
> ℹ️ ทุกครั้งที่ ingest จะ**เขียนทับทั้ง document** (`$replaceWith`) ลำดับฟิลด์จึงคงรูปเสมอ
> และฟิลด์เก่าที่เลิกใช้จะหายไปเองโดยไม่ต้องตามลบ

### `distance_songdee`

| ฟิลด์ | ที่มา | ความหมาย |
|---|---|---|
| `total_distance_km` | `totaldistance` | ระยะทางรวมทั้งวัน หน่วยกิโลเมตร<br>อาจไม่ตรงกับ `distance_km` ใน `violation_songdee` เพราะมาคนละ endpoint |

### `violation_songdee`

| ฟิลด์ | ที่มา | ความหมาย |
|---|---|---|
| `distance_km` | `distance` | ระยะทางที่วิ่งในวันนั้น หน่วยกิโลเมตร |
| `drive_hours` | `drivehrs` | เวลาขับรถจริง หน่วยชั่วโมง — ต้นทางเขียนว่า hrs แต่**ส่งมาเป็นวินาที** ระบบหาร 3600 ให้แล้ว |
| `work_hours` | `workhrs` | เวลาปฏิบัติงานรวม (รวมเวลาจอดรอ) หน่วยชั่วโมง — ต้นทางส่งเป็นวินาทีเช่นกัน |
| `violation_total` | คำนวณเอง | ผลรวม `driving` + `dms` + `adas` — คำนวณเองเพราะ `totals.violation` จากต้นทางเป็น 0 เสมอ |

#### `driving` — พฤติกรรมการขับขี่ (จับจากตัวรถ/GPS)

| ฟิลด์ | ที่มา | ความหมาย |
|---|---|---|
| `overspeed` | `os` | ขับเกินความเร็วกำหนด (รวมทุกถนน) |
| `overspeed_highway` | `hwy` | เกินความเร็ว เฉพาะบนทางหลวง |
| `overspeed_non_highway` | `nonhwy` | เกินความเร็ว เฉพาะนอกทางหลวง |
| `harsh_brake` | `hb` | เบรกกะทันหัน |
| `harsh_accel` | `ha` | ออกตัว/เร่งกะทันหัน |
| `harsh_corner` | `hc` | เข้าโค้งแรง/หักเลี้ยวกะทันหัน |
| `seatbelt` | `sb` | ไม่คาดเข็มขัดนิรภัย |
| `idle` | `idle` | จอดติดเครื่องนาน |
| `unauthorized_stop` | `unstp` | จอดนอกจุดที่อนุญาต |
| `unauthorized_route` | `unrd` | วิ่งออกนอกเส้นทางที่กำหนด |
| `banned_hour` | `banhr` | วิ่งในช่วงเวลาห้ามวิ่ง |
| `driver_change` | `cntdrv` | จำนวนครั้งที่เปลี่ยนคนขับ |
| `rss_on` | `rsson_count` | ระบบ RSS (Roll Stability) ทำงาน |
| `brake_pressure` | `brake_pressure` | แรงดันลมเบรกผิดปกติ |
| `rs`, `xc`, `yc` | เดิม | ⚠️ ผู้ให้บริการยังไม่ระบุความหมาย — คงชื่อเดิมไว้ |

#### `dms` — Driver Monitoring System (กล้องจับพฤติกรรมคนขับ)

| ฟิลด์ | ที่มา | ความหมาย |
|---|---|---|
| `fatigue` | `fatigue_cnt` | หลับใน/อ่อนล้า |
| `distraction` | `distraction_cnt` | เหม่อ/ไม่มองถนน |
| `eyes_not_registered` | `eyesnotreg_cnt` | กล้องจับดวงตาไม่ได้ (บังหน้า/แว่นดำ) |
| `yawning` | `yawning_cnt` | หาว |
| `drinking` | `drinking_cnt` | ดื่มน้ำ/เครื่องดื่มขณะขับ |
| `smoking` | `smoking_cnt` | สูบบุหรี่ขณะขับ |
| `phone_call` | `phonecall_cnt` | ใช้โทรศัพท์ขณะขับ |
| `no_driver` | `nodriverdms_cnt` | ไม่พบคนขับในที่นั่งขณะรถเคลื่อนที่ |
| `camera_cover` | `cameracover_cnt` | กล้อง DMS ถูกบัง/ปิด |

#### `adas` — Advanced Driver Assistance System (กล้องมองถนนหน้า)

| ฟิลด์ | ที่มา | ความหมาย |
|---|---|---|
| `headway` | `headway_cnt` | ขับจี้ท้าย ระยะห่างรถคันหน้าน้อยเกินไป |
| `forward_collision` | `fc_cnt` | เตือนเสี่ยงชนท้าย |
| `lane_left_departure` | `lldep_cnt` | ออกนอกเลนซ้ายโดยไม่เปิดไฟเลี้ยว |
| `lane_right_departure` | `rldep_cnt` | ออกนอกเลนขวาโดยไม่เปิดไฟเลี้ยว |

#### `totals` — ยอดรวมจากต้นทาง

| ฟิลด์ | ที่มา | ความหมาย |
|---|---|---|
| `drive` / `work` / `violation` | `totdrv` / `totwork` / `totvio` | ⚠️ ต้นทางส่ง `0` เสมอ (ยังไม่เปิดใช้) — ให้ใช้ `drive_hours`, `work_hours`, `violation_total` แทน |

ทุกค่าในกลุ่ม `driving` / `dms` / `adas` เป็น **จำนวนครั้ง ต่อรถ 1 คัน ต่อ 1 วัน**

---

## HINO CONNECT (onelink-iot.com)

ดึงรายงาน "driving summary" รายวันจาก HINO CONNECT เก็บลง collection `drivinglog_hino`
(1 document ต่อรถ 1 คัน ต่อ 1 วัน) — **idempotency/index model เดียวกับ `violation_songdee`/`distance_songdee` ทุกประการ** (upsert คีย์ `date_key + vehicle_no`, ดู [Index & ความปลอดภัยของข้อมูล](#index--ความปลอดภัยของข้อมูล) ด้านล่าง) และฟิลด์ร่วม (`vehicle_no`/`branch`/`brand`/`fleet`/`plant`/`date_key`/`etl_months`/`source`/`date`/`updated_at`/`ingested_at`) ก็มาจาก vehicle_master ด้วยกลไกเดียวกัน — ต่างกันแค่ `source = "hino"`

### Flow การเรียก API

1. `POST /users/auth/login` — login ด้วย `HINO_USERNAME`/`HINO_PASSWORD` ได้ `accessToken` + `redisKey` + `userId`
2. `POST /fleet/ListMember` — ขอรายชื่อรถทั้งหมดในบัญชี เอามาทำ `vid_list` (ตัว document ไม่ join field อื่นจาก endpoint นี้ เพราะ report endpoint ส่งชื่อรถ/ทะเบียนมาให้ครบอยู่แล้ว)
3. `POST /fleet/report/driving` (คนละโดเมน — มี "2" ต่อท้าย: `api-center2.onelink-iot.com`) — ส่ง `vid_list` ทั้งหมดในครั้งเดียว ได้ผลลัพธ์ทุกคันกลับมาในการเรียกเดียว

ทั้ง 3 endpoint header `Authorization` ส่ง JWT ดิบๆ (ไม่มี `Bearer` นำหน้า) และ `x-api-key` ส่ง `redisKey`

รถที่ยังไม่ลงทะเบียนทะเบียนใน HINO (ไม่มี `license_plate_no`) จะได้ `vehicle_no = null` — ไม่ตัดทิ้ง แต่จะถูกข้าม (skip) ตอนเขียนลง DB เหมือนพฤติกรรมเดิมของ `_upsert`

### `drivinglog_hino`

| ฟิลด์ | ที่มา | ความหมาย |
|---|---|---|
| `hino_fleet_name` | `fleet_name` | ชื่อ fleet ของ HINO เอง — ตั้งชื่อแยกจาก `fleet` (ของ vehicle_master) กันชนกัน |
| `distance_km` | `total_distance` | ระยะทางรวมทั้งวัน หน่วยกิโลเมตร |
| `duration_seconds` | `total_time` | ระยะเวลารวม — **สันนิษฐานหน่วยวินาที** (27606 ≈ 7.7 ชม./วัน สมเหตุสมผล) ผู้ให้บริการไม่ยืนยันหน่วยในเอกสาร |
| `speed_max_kmh` / `speed_min_kmh` / `speed_avg_kmh` | `speed_max` / `speed_min` / `speed_avg` | ความเร็วสูงสุด/ต่ำสุด/เฉลี่ย กม./ชม. |
| `fuel_used_liters` | `fuel_used` | น้ำมันที่ใช้ หน่วยลิตร |
| `fuel_consumption_km_per_liter` | `fuel_cons` | อัตราสิ้นเปลือง กม./ลิตร |
| `carbon_footprint_kg` | `carbon_footprint` | คาร์บอนฟุตพรินต์ หน่วยกิโลกรัม |
| `overspeed_count` | `overspd_total` | จำนวนครั้งขับเกินความเร็ว |
| `overspeed_time` | `overspd_time` | ⚠️ **หน่วยไม่ยืนยันจากผู้ให้บริการ** |
| `overspeed_distance_km` | `overspd_distance` | ระยะทางที่ขับเกินความเร็ว กม. |
| `park_engine_on_count` | `park_with_engine_on_count` | จำนวนครั้งจอดติดเครื่อง |
| `park_engine_on_time` | `park_with_engine_on_time` | ⚠️ **หน่วยไม่ยืนยันจากผู้ให้บริการ** |
| `trip_count` | `count` | ⚠️ ชื่อฟิลด์ต้นทางไม่มีคำอธิบาย — `trip_count` เป็นการตั้งชื่อที่ดีที่สุดเท่าที่เดาได้ |

#### `events` — ตัวนับพฤติกรรม/เหตุการณ์รายวัน (เทียบเท่า `driving`/`dms`/`adas` ของ SONGDEE)

| ฟิลด์ | ที่มา | ความหมาย |
|---|---|---|
| `overspeed_alerts` | `dlt_overspd` | แจ้งเตือนขับเกินความเร็ว |
| `continuous_driving_4h` / `continuous_driving_8h` | `dlt_driving4h` / `dlt_driving8h` | ขับต่อเนื่องเกิน 4 / 8 ชม. โดยไม่พัก |
| `card_not_swiped` | `dlt_notswipe` | ไม่รูดบัตรคนขับ |
| `driver_mismatch` | `dlt_unmached` | บัตรคนขับไม่ตรงกับที่ลงทะเบียน |
| `card_unplugged` | `dlt_unplug` | ถอดบัตรคนขับระหว่างขับ |
| `pto_activation` | `pto_count` | เปิดใช้งาน PTO |
| `power_mode` | `power_mode_count` | ⚠️ ผู้ให้บริการยังไม่ระบุความหมาย — คงชื่อเดิม |
| `parking_brake` | `parking_brake_count` | ใช้เบรกมือ |
| `idle_up_switch` | `idle_up_switch_count` | ⚠️ ผู้ให้บริการยังไม่ระบุความหมาย — คงชื่อเดิม |
| `overspeed_tier_1..4` | `overspd_hino_1..4` | ⚠️ HINO มี threshold overspeed ของตัวเอง 4 ระดับ — ไม่มีเอกสารยืนยัน threshold แต่ละระดับ |

ทุกค่าในกลุ่ม `events` เป็น **จำนวนครั้ง ต่อรถ 1 คัน ต่อ 1 วัน**

---

## THAI TRACKING (tttwli.com)

ดึง **"รายงานสรุปกิจกรรมประจำวัน"** รายวัน เก็บลง collection `drivinglog_thaitracking`
(1 document ต่อรถ 1 คัน ต่อ 1 วัน) — idempotency/index model และฟิลด์ร่วมเหมือนกับ collection
อื่นทุกประการ ต่างกันแค่ `source = "thaitracking"`

> ⚠️ **เว็บนี้ไม่มี REST API** — ยืนยันจากการอ่านซอร์สจริงของเว็บ (`Reports/reports.js`):
> รายงานคำนวณ**ฝั่ง browser** จาก raw GPS ping ที่ดึงผ่าน socket.io (`reports.loadData()` เปิด
> connection ไป `<host>:8082` แล้ว emit `getData` ทีละคัน) แล้วรันตัวนับ state-machine เอง
> การ reverse-engineer สูตรคำนวณนี้ใหม่ใน Python เสี่ยงเพี้ยนจากของจริงแบบไม่รู้ตัว — โค้ดจึง
> **ขับหน้าเว็บจริงด้วย headless Chromium (Playwright)** login ตามปกติ เปิดรายงาน ตั้งวันที่/
> เลือกรถทุกคัน กด Load แล้วอ่านค่าที่ตารางแสดงจริงกลับมา (ดู `app/services/thaitracking.py`
> และ `ThaiTrackingClient.get_daily_report`) — ตัวเลขจึงตรงกับที่คนเข้าเว็บเห็นเป๊ะ ไม่ใช่การเดา

### `drivinglog_thaitracking`

| ฟิลด์ | ที่มา (คอลัมน์บนเว็บ) | ความหมาย |
|---|---|---|
| `driver_name` / `driver_name_2` | พนักงานขับรถ / พนักงานขับรถ2 | `null` เมื่อเว็บแสดง `-` |
| `start_time` / `end_time` | เวลาเริ่มงาน / เวลาจบงาน | datetime **UTC** — เว็บ format ด้วย UTC getters ตรงๆ (ไม่ใช่เวลาไทยแม้จะดูเหมือน) |
| `work_duration_seconds` | ระยะเวลาทำงาน | แปลงจาก `HH:MM:SS` เป็นวินาที |
| `idle_duration_seconds` | เวลาจอดไม่ดับเครื่อง | แปลงจาก `HH:MM:SS` เป็นวินาที |
| `parked_duration_seconds` | เวลาจอดดับเครื่อง | แปลงจาก `HH:MM:SS` เป็นวินาที |
| `distance_km` | ระยะทาง | กิโลเมตร |
| `overspeed_duration_seconds` | เวลาวิ่งเร็วเกินกำหนด | แปลงจาก `HH:MM:SS` เป็นวินาที |
| `overspeed_count` | เกินกำหนด/ครั้ง | จำนวนครั้ง |
| `speed_avg_kmh` | ความเร็วเฉลี่ย | กม./ชม. |
| `remark` | หมายเหตุ | `null` เมื่อเว็บแสดง `-` |

รายชื่อรถที่ใช้ดึงคือฟลีทปัจจุบัน (กลุ่มรถ "ทั้งหมด") เพราะตัวเว็บเองก็ไม่มีตัวเลือกดูองค์ประกอบ
ฟลีทย้อนหลัง — backfill วันเก่าๆ จึงอาจไม่ครอบคลุมรถที่ปลดระวางไปแล้วก่อนวันที่ดึง

---

## DTC (gps.dtc.co.th)

ดึง **"รายงานสรุปข้อมูลการเดินทาง"** รายวัน (SRS ข้อ 3.7 `getSummaryTripReport`) เก็บลง
collection `drivinglog_dtc` (1 document ต่อรถ 1 คัน ต่อ 1 วัน) — idempotency/index model และ
ฟิลด์ร่วมเหมือนกับ collection อื่นทุกประการ ต่างกันแค่ `source = "dtc"`

ทุก request แนบ `api_token_key` ไปในตัว body ตรงๆ ไม่มีขั้นตอน login แยกแบบ SONGDEE/HINO —
เรียก `getVehicleMaster` ก่อนเพื่อผูก `license_plate` เข้ากับ `gps_id` (บางคันยังไม่กรอกทะเบียน
ในระบบ DTC เอง โค้ด fallback ไปใช้ `vehicle_name` แทน) แล้วค่อยเรียก `getSummaryTripReport`

> ⚠️ **DTC จำกัด 3 requests/นาที/IP** (HTTP 429) และขู่ล็อกบัญชีถ้าเกินโควตา (HTTP 423) —
> `ingest_dtc_day` ยิงแค่ 2 คำขอ/รอบจึงไม่ชนลิมิต ส่วน `ingest_dtc_range` (backfill ยาวๆ) รวม
> หลายวันเป็น chunk เดียวต่อคำขอ (`getSummaryTripReport` รับช่วงวันที่กว้างได้) แล้ว sleep
> ระหว่าง chunk แทนการยิงทีละวันแบบ HINO/THAI TRACKING

### `drivinglog_dtc`

| ฟิลด์ | ที่มา | ความหมาย |
|---|---|---|
| `gps_id` | `gps_id` | รหัสอุปกรณ์ GPS ของ DTC — เก็บไว้ debug/join ย้อนกลับ |
| `dtc_truck_name` | `truck_name` | ชื่อรถของ DTC เอง — ตั้งชื่อแยกจาก `vehicle_no` (มาตรฐาน `สบ.xx-xxxx`) กันชนกัน |
| `distance_km` | `distance` | ระยะทางรวมทั้งวัน กิโลเมตร |
| `fuel_amount_liters` | `fuel_amount` | น้ำมันจริงจากเซนเซอร์ถัง — ใช้เป็นค่าหลัก (มีค่าแม้รถไม่มี ECU) |
| `ecu_fuel_amount_liters` | `ecu_fuel_amount` | น้ำมันจาก ECU เท่านั้น — เป็น `0` เสมอถ้ารถไม่ได้เชื่อม ECU |
| `fuel_consumption_km_per_liter` | `ecu_fuel_consumption` | อัตราสิ้นเปลือง กม./ลิตร (มาจาก ECU เช่นกัน) |
| `driver_count` | `count_of_driver` | จำนวนคนขับที่พบในวันนั้น |
| `run_time_minutes` | `total_run_time` | เวลาวิ่งรวม หน่วยนาที |
| `idle_time_minutes` | `total_idle_time` | เวลาจอดไม่ดับเครื่องรวม หน่วยนาที |
| `gps_loss_count` | `count_of_gps_loss` | จำนวนครั้งสัญญาณ GPS หลุด |

#### `events` — ตัวนับพฤติกรรม/เหตุการณ์รายวัน (เทียบเท่า `events` ของ HINO)

| ฟิลด์ | ที่มา | ความหมาย |
|---|---|---|
| `no_card_swipe` | `count_of_no_slash_card` | ขับรถโดยไม่รูดบัตรแสดงตน |
| `drive_overtime_4hr` / `drive_overtime_8hr` | `count_of_drive_overtime4hr` / `8hr` | ขับต่อเนื่องเกิน 4 / 8 ชม. |
| `stop` | `count_of_stop` | จอดรถดับเครื่อง |
| `idling` | `count_of_idling` | จอดรถไม่ดับเครื่อง |
| `idling_over_limit` | `count_of_idling_over_time_limit` | จอดไม่ดับเครื่องเกินเวลาที่กำหนด |
| `overspeed` | `count_of_overspeed` | ความเร็วเกินกำหนด |
| `overspeed_over_limit` | `count_of_overspeed_over_time_limit` | ความเร็วเกินกำหนด เกินระยะเวลาที่ตั้งไว้ |
| `harsh_brake` / `harsh_accel` | `count_of_hd` / `count_of_ha` | เบรกกะทันหัน / ออกตัวกะทันหัน |
| `use_battery` | `count_of_use_batt` | ใช้แบตเตอรี่ของอุปกรณ์ (ไฟรถดับ/หลุด) |
| `hazard_status` / `overspeed_in_hazard` | `count_of_hazard_status` / `count_of_overspeed_in_hazard` | แจ้งเตือน/ความเร็วเกินภายในจุดเสี่ยง |
| `pto1`..`pto7` | `count_of_pto1`..`7` | เปิดใช้งาน PTO แต่ละช่อง |
| `ignition` | `count_of_ignition` | ⚠️ ไม่มีในเอกสาร SRS ข้อ 3.7 แต่ API จริงส่งมาด้วยเสมอ — จำนวนครั้งสวิตช์กุญแจ |

ทุกค่าในกลุ่ม `events` เป็น **จำนวนครั้ง ต่อรถ 1 คัน ต่อ 1 วัน**

---

## Index & ความปลอดภัยของข้อมูล

สร้างอัตโนมัติทุกครั้งที่รัน ingest — ชุด index เดียวกันนี้ใช้กับ**ทั้ง 5 collection**
(`violation_songdee` / `distance_songdee` / `drivinglog_hino` / `drivinglog_thaitracking` /
`drivinglog_dtc`):

| Index | Unique | เหตุผล |
|---|---|---|
| `date_key + vehicle_no` | ✅ | **กันข้อมูลซ้ำ** — รันวันเดิมซ้ำจะเป็นการอัปเดตทับ ไม่เพิ่มแถวใหม่ |
| `date` | – | query ตามช่วงวันที่ |
| `vehicle_no + date` | – | query ประวัติรายคัน |
| `etl_months + vehicle_no` | – | รายงานรายเดือน / group ตามคัน |
| `etl_months + branch` | – | รายงานรายเดือนแยกตามสาขา |
| `etl_months + fleet` | – | รายงานรายเดือนแยกตามฟลีท |

ตัวอย่าง query รายเดือน:

```js
db.violation_songdee.find({ etl_months: "2026-08" })
db.distance_songdee.aggregate([
  { $match: { etl_months: "2026-08" } },
  { $group: { _id: "$vehicle_no", km: { $sum: "$total_distance_km" } } },
  { $sort: { km: -1 } }
])
```

การเขียนใช้ `upsert` ทั้งหมด → รันซ้ำได้ปลอดภัย และ backfill ทับของเดิมได้

---

## `etl_log` — log ผลการ ingest รายวัน

ทุกครั้งที่ ingest 1 วันของ 1 source (`ingest_day` / `ingest_hino_day` / `ingest_thaitracking_day` /
`ingest_dtc_day` และ backfill ที่เรียกผ่านฟังก์ชันเหล่านี้ใน `app/services/ingest.py`) จะบันทึกผล
ลง collection `etl_log` เสมอ — **append-only** (insert ทุกครั้ง ไม่ upsert) เพื่อให้เห็นประวัติ
ทุกรอบที่รัน รวมถึงรอบที่ error ก่อนจะสำเร็จทีหลัง (ต่างจาก collection ข้อมูล GPS ด้านบนที่ upsert
ทับ — `etl_log` เป็น log จริงๆ ไม่ใช่ state ปัจจุบัน)

| ฟิลด์ | ชนิด | ความหมาย |
|---|---|---|
| `source` | string | `songdee` \| `hino` \| `thaitracking` \| `dtc` |
| `date_key` | string | วันที่ที่ ingest เช่น `"2026-08-23"` |
| `etl_months` | string | `"2026-08"` — ไว้ query/สรุปรายเดือน |
| `status` | string | `success` \| `error` |
| `started_at` / `finished_at` | datetime | เวลาเริ่ม/จบของรอบนั้น (UTC) |
| `duration_seconds` | number | เวลาที่ใช้ทั้งรอบ |
| `result` | object \| null | ผลลัพธ์เต็ม (`fetched`/`written`/`plates_without_master` ฯลฯ) — มีเฉพาะตอน `status = success` |
| `error_type` | string \| null | ชื่อ exception class — มีเฉพาะตอน `status = error` |
| `error_message` | string \| null | ข้อความ error — มีเฉพาะตอน `status = error` |

การเขียน log เองไม่มีทาง fail แล้วทำ ingest ที่สำเร็จ/ล้มเหลวอยู่แล้วพังซ้ำ (ครอบด้วย try/except
แยกต่างหาก) — และ `--dry-run` **ไม่เขียน** `etl_log` เพราะไม่ได้เขียน MongoDB จริง

ตัวอย่าง query:

```js
// ดูว่า source ไหน error บ้างในเดือนนี้
db.etl_log.find({ etl_months: "2026-08", status: "error" })

// สถานะล่าสุดของแต่ละวันของ source เดียว (เทียบเท่า /etl/log/summary)
db.etl_log.find({ source: "dtc" }).sort({ finished_at: -1 }).limit(10)
```

หรือผ่าน API: `GET /etl/log?status=error` (ดูทุก attempt) / `GET /etl/log/summary?days=14`
(ดูเฉพาะผลล่าสุดของแต่ละวัน — เหมาะทำ dashboard/แจ้งเตือน)

---

## โครงสร้างโปรเจกต์

```
mongodb/
├── app/
│   ├── config.py            # โหลด .env (local → ../.env)
│   ├── mongodb.py           # client, collections, indexes
│   ├── main.py              # FastAPI
│   ├── services/
│   │   ├── songdee.py       # SONGDEE API client + แปลงเป็น document
│   │   ├── hino.py          # HINO CONNECT API client + แปลงเป็น document
│   │   ├── thaitracking.py  # THAI TRACKING — ขับ headless browser + แปลงเป็น document
│   │   ├── dtc.py           # DTC API client + แปลงเป็น document
│   │   ├── vehicle_master.py# map ทะเบียน → branch/brand/fleet/plant
│   │   └── ingest.py        # ดึง → enrich → upsert (idempotent) — ทั้ง 4 source
│   └── utils/
│       ├── plate.py         # แปลงทะเบียน → สบ.xx-xxxx
│       └── dates.py         # วันที่อิง Asia/Bangkok
├── jobs/
│   ├── daily_gps.py         # SONGDEE job
│   ├── daily_hino.py        # HINO CONNECT job
│   ├── daily_thaitracking.py# THAI TRACKING job (ใช้ Playwright/Chromium)
│   ├── daily_dtc.py         # DTC job
│   └── preflight.py         # เช็ค env/mongo/API ก่อนรันจริง — python -m jobs.preflight --source <name>
├── .github/workflows/
│   ├── gps_daily_songdee.yml      # 09:00 น. ไทย
│   ├── gps_daily_hino.yml         # 09:05 น. ไทย
│   ├── gps_daily_thaitracking.yml # 09:10 น. ไทย
│   └── gps_daily_dtc.yml          # 09:15 น. ไทย
├── requirements.txt
└── .env / .env.example
```

---

## Deploy (GitHub Actions)

**แยก workflow 1 ไฟล์ต่อ 1 source** (ตั้งชื่อไฟล์/`name:`/concurrency group ตาม source ทุกตัว
กันงานของ source หนึ่งไปบล็อกหรือทำให้อีก source fail โดยไม่เกี่ยวข้องกัน):

| Workflow | รัน | เวลา (ไทย) | cron (UTC) |
|---|---|---|---|
| `gps_daily_songdee.yml` | `python -m jobs.daily_gps` | 09:00 | `0 2 * * *` |
| `gps_daily_hino.yml` | `python -m jobs.daily_hino` | 09:05 | `5 2 * * *` |
| `gps_daily_thaitracking.yml` | `python -m jobs.daily_thaitracking` | 09:10 | `10 2 * * *` |
| `gps_daily_dtc.yml` | `python -m jobs.daily_dtc` | 09:15 | `15 2 * * *` |

> ⚠️ GitHub Actions ใช้ **UTC** เสมอ — ตั้ง `TZ` ใน runner ไม่มีผลกับ cron
> `09:00 Asia/Bangkok` = `02:00 UTC` → `cron: "0 2 * * *"` (และไล่ +5 นาทีต่อ workflow)
> ตัว job อ่านวันที่จาก `Asia/Bangkok` เอง (ดู `app/utils/dates.py`) จึงได้ "เมื่อวาน" ถูกต้อง
> เวลาทั้ง 4 เยื้องกัน **5 นาที** เพื่อไม่ให้ทุก workflow แย่ง runner/ต่อ MongoDB พร้อมกันเป๊ะ —
> ไม่กระทบความถูกต้องของข้อมูล เพราะ cron ของ GitHub เองก็อาจหน่วง 5–30 นาทีอยู่แล้ว และทุก job
> ดึงข้อมูล "เมื่อวาน" เสมอ (ไม่ผูกกับเวลาปัจจุบันตอนรัน)

### ขั้นตอน push ครั้งแรก

repo ถูก `git init` + commit ไว้ให้แล้ว (branch `main`) เหลือแค่:

```bash
cd C:\Users\Lenovo\Desktop\FastAPI\mongodb
git remote add origin https://github.com/<org>/<repo>.git
git push -u origin main
```

### ตั้ง Secrets (จำเป็น — ไม่งั้น job จะ fail)

`Settings → Secrets and variables → Actions → New repository secret`

**ใช้ร่วมกันทุก workflow**

| Secret | ค่า |
|---|---|
| `MONGO_URI` | connection string เดียวกับใน `../.env` |

**เฉพาะ workflow ของ source นั้นๆ**

| Workflow | Secrets ที่ต้องตั้งเพิ่ม |
|---|---|
| `gps_daily_songdee.yml` | `SONGDEE_USERNAME`, `SONGDEE_PASSWORD` |
| `gps_daily_hino.yml` | `HINO_USERNAME`, `HINO_PASSWORD` |
| `gps_daily_thaitracking.yml` | `THAITRACKING_USERNAME`, `THAITRACKING_PASSWORD` |
| `gps_daily_dtc.yml` | `DTC_API_TOKEN_KEY` |

> 🔐 `.env` ถูก `.gitignore` ไว้ — **อย่า commit ขึ้น repo** ค่า credential ทั้งหมดต้องมาจาก Secrets เท่านั้น

> ℹ️ **`jobs/preflight.py` แยกเช็คต่อ source แล้ว** (`--source songdee|hino|thaitracking|dtc`)
> แต่ละ workflow เรียกด้วย `--source` ของตัวเองเท่านั้น จึงไม่ต้องมี secrets ของ source อื่นก็ผ่านได้ —
> ไม่มีปัญหา cross-source secret แบบที่เคยเกิดตอนยังใช้ preflight ตัวเดียวรวมทุก source

### สั่งรันเอง / backfill ผ่านหน้าเว็บ

แท็บ `Actions → เลือก workflow ของ source ที่ต้องการ → Run workflow` ใส่ได้ทั้ง

- `date` — ดึงวันเดียว เช่น `2026-08-23`
- `start` + `end` — backfill ช่วงวันที่ (DTC จะ chunk คำขอเองตาม rate limit ให้อัตโนมัติ)

### ข้อควรรู้

- cron ของ GitHub อาจหน่วง 5–30 นาทีช่วงระบบมีงานเยอะ — งานนี้ดึงย้อนหลัง 1 วันจึงไม่กระทบ
- `concurrency` แยก group ตาม source — scheduled run ชนกับ backfill ที่กดเองของ **source เดียวกัน** เท่านั้น
- job คืน exit code ≠ 0 เมื่อพลาด → เห็นเป็น ❌ ใน Actions ทันที
- **MongoDB Atlas / DigitalOcean ต้องเปิดให้ GitHub runner เข้าถึงได้** ถ้าตั้ง IP allowlist ไว้
  ต้องอนุญาต `0.0.0.0/0` หรือใช้ self-hosted runner (IP ของ GitHub runner เปลี่ยนตลอด)
- **THAI TRACKING เท่านั้นที่ต้องติดตั้ง Chromium เพิ่ม** (`python -m playwright install --with-deps chromium`)
  — workflow ทำให้อัตโนมัติแล้ว แต่ทำให้รันช้ากว่า source อื่น และต้องใช้ `timeout-minutes` สูงกว่า (60 นาที)
- **DTC จำกัด 3 requests/นาที/IP** — ingest รายวันปกติไม่ชนลิมิต แต่ backfill ช่วงยาวมากๆ ผ่านหน้าเว็บ
  ควรรันครั้งเดียวแล้วรอจนจบ อย่ากด `Run workflow` ซ้ำระหว่างที่ backfill เดิมยังรันอยู่
