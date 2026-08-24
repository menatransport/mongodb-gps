# GPS Tracking — SONGDEE → MongoDB

ดึงข้อมูล GPS รายวันจาก SONGDEE (vehtec.ai) มาแปลงเป็นรูปแบบมาตรฐาน แล้วเก็บลง MongoDB `db = gps`

| Collection | ที่มา | 1 document คือ |
|---|---|---|
| `violation_songdee` | `GetVehicleViolation` | รถ 1 คัน ต่อ 1 วัน |
| `distance_songdee` | `GetVehicleDistance` | รถ 1 คัน ต่อ 1 วัน |

⏰ **Schedule: ทุกวัน 09:00 น. (Asia/Bangkok) ผ่าน GitHub Actions** — ดู [Deploy](#deploy-github-actions)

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
python -m jobs.daily_gps                            # เมื่อวาน (Asia/Bangkok)
python -m jobs.daily_gps --date 2026-08-23          # วันที่ระบุ
python -m jobs.daily_gps --start 2026-08-01 --end 2026-08-23   # backfill
python -m jobs.daily_gps --dry-run                  # ดึง+แปลง แต่ไม่เขียน DB
```

exit code ไม่ใช่ 0 เมื่อรันพลาด — ใช้เป็นสัญญาณให้ scheduler จับ error ได้

### API

```bash
uvicorn app.main:app --reload --port 8000
```

| Method | Path | ใช้ทำอะไร |
|---|---|---|
| GET | `/health` | เช็คการเชื่อมต่อ MongoDB |
| GET | `/gps/status` | ดูว่าแต่ละ collection มีข้อมูลถึงวันไหน |
| POST | `/ingest/gps?date=YYYY-MM-DD` | ดึง 1 วัน (ไม่ใส่ = เมื่อวาน) |
| POST | `/ingest/gps/range?start=&end=` | backfill ช่วงวันที่ |
| GET | `/gps/violations?month=&date_from=&date_to=&vehicle_no=&branch=&fleet=&plant=&brand=&limit=&skip=` | อ่านข้อมูล violation |
| GET | `/gps/distances?month=&date_from=&date_to=&vehicle_no=&branch=&fleet=&plant=&brand=&limit=&skip=` | อ่านข้อมูล distance |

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

## Index & ความปลอดภัยของข้อมูล

สร้างอัตโนมัติทุกครั้งที่รัน ingest:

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

## โครงสร้างโปรเจกต์

```
mongodb/
├── app/
│   ├── config.py            # โหลด .env (local → ../.env)
│   ├── mongodb.py           # client, collections, indexes
│   ├── main.py              # FastAPI
│   ├── services/
│   │   ├── songdee.py       # API client + แปลงเป็น document
│   │   ├── vehicle_master.py# map ทะเบียน → branch/brand/fleet/plant
│   │   └── ingest.py        # ดึง → enrich → upsert (idempotent)
│   └── utils/
│       ├── plate.py         # แปลงทะเบียน → สบ.xx-xxxx
│       └── dates.py         # วันที่อิง Asia/Bangkok
├── jobs/
│   └── daily_gps.py         # job สำหรับ schedule 09:00
├── requirements.txt
└── .env / .env.example
```

---

## Deploy (GitHub Actions)

Workflow อยู่ที่ `.github/workflows/gps_daily.yml` — รัน `python -m jobs.daily_gps` (ดึงเมื่อวาน)
**ทุกวัน 09:00 น. เวลาไทย**

> ⚠️ GitHub Actions ใช้ **UTC** เสมอ — ตั้ง `TZ` ใน runner ไม่มีผลกับ cron
> `09:00 Asia/Bangkok` = `02:00 UTC` → `cron: "0 2 * * *"`
> ตัว job อ่านวันที่จาก `Asia/Bangkok` เอง (ดู `app/utils/dates.py`) จึงได้ "เมื่อวาน" ถูกต้อง

### ขั้นตอน push ครั้งแรก

repo ถูก `git init` + commit ไว้ให้แล้ว (branch `main`) เหลือแค่:

```bash
cd C:\Users\Lenovo\Desktop\FastAPI\mongodb
git remote add origin https://github.com/<org>/<repo>.git
git push -u origin main
```

### ตั้ง Secrets (จำเป็น — ไม่งั้น job จะ fail)

`Settings → Secrets and variables → Actions → New repository secret`

| Secret | ค่า |
|---|---|
| `MONGO_URI` | connection string เดียวกับใน `../.env` |
| `SONGDEE_USERNAME` | username ของ SONGDEE |
| `SONGDEE_PASSWORD` | password ของ SONGDEE |

> 🔐 `.env` ถูก `.gitignore` ไว้ — **อย่า commit ขึ้น repo** ค่า credential ทั้งหมดต้องมาจาก Secrets เท่านั้น

### สั่งรันเอง / backfill ผ่านหน้าเว็บ

แท็บ `Actions → GPS Daily Ingest → Run workflow` ใส่ได้ทั้ง

- `date` — ดึงวันเดียว เช่น `2026-08-23`
- `start` + `end` — backfill ช่วงวันที่

### ข้อควรรู้

- cron ของ GitHub อาจหน่วง 5–30 นาทีช่วงระบบมีงานเยอะ — งานนี้ดึงย้อนหลัง 1 วันจึงไม่กระทบ
- `concurrency` ตั้งไว้กัน scheduled run ชนกับ backfill ที่กดเอง
- job คืน exit code ≠ 0 เมื่อพลาด → เห็นเป็น ❌ ใน Actions ทันที
- **MongoDB Atlas / DigitalOcean ต้องเปิดให้ GitHub runner เข้าถึงได้** ถ้าตั้ง IP allowlist ไว้
  ต้องอนุญาต `0.0.0.0/0` หรือใช้ self-hosted runner (IP ของ GitHub runner เปลี่ยนตลอด)
