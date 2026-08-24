USE FASTAPI WITH MONGODB

API GPS VEHICLE TRACKING 

ดึงข้อมูลทุกวันเวลาตอน 9:00 เพื่อดึงข้อมูลของ yesterday และเก็บลงใน MongoDB db_name = gps

ต้องการปรับ format ทะเบียนรถให้อยู่ในรูป สบ.xx-xxxx ด้วยโดย X เป็นตัวเลข

1. SONGEDEE GPS
1.1. get token : http://www.vehtec.ai/api/VTService.svc/GetToken?username={SONGDEE_USERNAME}&Password={SONGDEE_PASSWORD}
     (username/password จริงอยู่ใน .env ซึ่ง gitignore ไว้ — ห้ามเขียนลงไฟล์ที่ commit)
1.2  get vehicle status : http://www.vehtec.ai/api/VTService.svc/GetVehicleViolation?jtoken={}&requireddate={ysterday} to collection name = violation_songdee
1.3  get distance : http://www.vehtec.ai/api/VTService.svc/GetVehicleDistance?jtoken={}&requireddate={ysterday} to collection name = distance_songdee

ช่วยทำเป็น job schedule ให้รันทุกวันเวลา 9:00 เพื่อดึงข้อมูลของ yesterday และเก็บลงใน MongoDB db_name = gps

Architecture
             ทุกวัน 09:00 Thailand
                     │
                     ▼
              GitHub Actions
                     │
                     │ run Python
                     ▼
              FastAPI / Python
                     │
          ┌──────────┴──────────┐
          ▼                     ▼
   SONGDEE GPS API         MongoDB Atlas
          │                     │
          ├─ Violation           ├─ violation_songdee
          └─ Distance            └─ distance_songdee

Structure 
    gps-tracking/
    │
    ├── app/
    │   ├── __init__.py
    │   ├── main.py
    │   ├── config.py
    │   ├── mongodb.py
    │   │
    │   ├── services/
    │   │   └── songdee.py
    │   │
    │   └── utils/
    │       └── plate.py
    │
    ├── jobs/
    │   └── daily_gps.py
    │
    ├── .github/
    │   └── workflows/
    │       └── gps_daily.yml
    │
    ├── requirements.txt
    ├── .gitignore
    └── README.md