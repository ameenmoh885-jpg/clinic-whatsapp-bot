"""
بوت واتساب للعيادات (السوق الخليجي) - WhatsApp Clinic Bot
======================================================
"""

import os
import json
import sqlite3
import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from typing import Optional

import httpx
from fastapi import FastAPI, Request, Response, HTTPException
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# 1. الإعدادات العامة (Configuration)
# ---------------------------------------------------------------------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("clinic_bot")

TIMEZONE = ZoneInfo(os.getenv("CLINIC_TIMEZONE", "Asia/Riyadh"))
WHATSAPP_TOKEN = os.getenv("WHATSAPP_TOKEN", "")
WHATSAPP_PHONE_NUMBER_ID = os.getenv("WHATSAPP_PHONE_NUMBER_ID", "")
WEBHOOK_VERIFY_TOKEN = os.getenv("WEBHOOK_VERIFY_TOKEN", "clinic_verify_token_2026")
WHATSAPP_API_VERSION = os.getenv("WHATSAPP_API_VERSION", "v21.0")

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
GOOGLE_CALENDAR_ID = os.getenv("GOOGLE_CALENDAR_ID", "")
GOOGLE_SERVICE_ACCOUNT_FILE = os.getenv("GOOGLE_SERVICE_ACCOUNT_FILE", "service_account.json")
GOOGLE_SHEET_WEBHOOK_URL = os.getenv("GOOGLE_SHEET_WEBHOOK_URL", "")

GREEN_API_URL = os.getenv("GREEN_API_URL", "https://api.green-api.com")
GREEN_ID_INSTANCE = os.getenv("GREEN_ID_INSTANCE", "")
GREEN_API_TOKEN = os.getenv("GREEN_API_TOKEN", "")

RECEPTION_ALERT_PHONE = os.getenv("RECEPTION_ALERT_PHONE", "")
DB_PATH = os.getenv("DB_PATH", "clinic_bot.db")

CLINIC_PROFILE = {
    "name": os.getenv("CLINIC_NAME", "عيادة النخبة التخصصية"),
    "city": os.getenv("CLINIC_CITY", "الرياض - حي العليا"),
    "working_hours": os.getenv("CLINIC_HOURS", "السبت إلى الخميس، من 9:00 صباحاً حتى 9:00 مساءً"),
    "location_url": os.getenv("CLINIC_MAPS_URL", "https://maps.google.com/?q=Riyadh"),
    "services": [
        {"name": "كشفية استشاري", "price": "250 ريال", "duration_min": 30},
        {"name": "تنظيف وتلميع الأسنان", "price": "300 ريال", "duration_min": 45},
        {"name": "استشارة جلدية وليزر", "price": "200 ريال", "duration_min": 30},
    ],
    "doctors": [
        "د. فهد العتيبي (طب وتجميل الأسنان)",
        "د. سارة القحطاني (الأمراض الجلدية والليزر)",
    ],
}

SYSTEM_PROMPT = f"""
أنت موظف/موظفة استقبال ذكي في "{CLINIC_PROFILE['name']}" ({CLINIC_PROFILE['city']}).
تحدث بلهجة خليجية بيضاء، مهذبة، ودودة، ومختصرة جداً (سطرين إلى 4 أسطر كحد أقصى).

القواعد الصارمة:
1. لا تؤلف أي أسعار أو أسماء أطباء أو خدمات غير موجودة في بيانات العيادة التالية:
   {json.dumps(CLINIC_PROFILE, ensure_ascii=False)}
2. يُمنع منعاً باتاً تقديم أي تشخيص طبي أو وصف أدوية. إذا وصف المريض أعراضاً طارئة (مثل ألم صدر شديد، نزيف، ضيق تنفس)، اعتذر بلطف واطلب منه التوجه لأقرب طوارئ فوراً، وأرجع action="handoff".
3. إذا طلب المريض التحدث مع موظف بشري أو استفسر عن حالة طبية معقدة، أرجع action="handoff".
4. لحجز موعد، تأكد من جمع: (الاسم الكامل، الخدمة المطلوبة، التاريخ والوقت المفضل).
   عند اكتمال البيانات، أرجع JSON يحتوي على:
   - "reply": الرد النصي للمريض
   - "action": أحد القيم ("none" | "book" | "cancel" | "handoff")
   - "booking": إذا كان action="book"، ضع {{"patient_name": "...", "service": "...", "datetime_iso": "YYYY-MM-DDTHH:MM:SS"}} وإلا null.

أجب دائماً بصيغة JSON صالحة فقط بدون أي نص خارجها.
"""

# ---------------------------------------------------------------------------
# 2. قاعدة البيانات المحلية (SQLite)
# ---------------------------------------------------------------------------
def init_db():
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS appointments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                patient_phone TEXT NOT NULL,
                patient_name TEXT NOT NULL,
                service TEXT NOT NULL,
                appointment_dt TEXT NOT NULL,
                calendar_event_id TEXT,
                status TEXT DEFAULT 'confirmed',
                reminded_24h INTEGER DEFAULT 0,
                reminded_2h INTEGER DEFAULT 0,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS conversations (
                phone TEXT PRIMARY KEY,
                handoff_active INTEGER DEFAULT 0,
                history_json TEXT DEFAULT '[]',
                updated_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.commit()


def get_conversation(phone: str) -> tuple[bool, list]:
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT handoff_active, history_json FROM conversations WHERE phone = ?",
            (phone,),
        ).fetchone()
        if not row:
            return False, []
        return bool(row[0]), json.loads(row[1])


def save_conversation(phone: str, history: list, handoff: bool = False):
    trimmed = history[-10:]
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            INSERT INTO conversations (phone, handoff_active, history_json, updated_at)
            VALUES (?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(phone) DO UPDATE SET
                handoff_active = excluded.handoff_active,
                history_json = excluded.history_json,
                updated_at = CURRENT_TIMESTAMP
            """,
            (phone, int(handoff), json.dumps(trimmed, ensure_ascii=False)),
        )
        conn.commit()


# ---------------------------------------------------------------------------
# 3. التكامل مع Google Calendar و Google Sheets
# ---------------------------------------------------------------------------
def create_google_calendar_event(patient_name: str, phone: str, service: str, start_dt: datetime) -> Optional[str]:
    if not GOOGLE_CALENDAR_ID or not os.path.exists(GOOGLE_SERVICE_ACCOUNT_FILE):
        logger.info("Google Calendar غير مفعّل؛ تم حفظ الموعد في قاعدة البيانات المحلية فقط.")
        return None

    try:
        from google.oauth2 import service_account
        from googleapiclient.discovery import build

        creds = service_account.Credentials.from_service_account_file(
            GOOGLE_SERVICE_ACCOUNT_FILE,
            scopes=["https://www.googleapis.com/auth/calendar"],
        )
        calendar_service = build("calendar", "v3", credentials=creds)
        end_dt = start_dt + timedelta(minutes=30)

        event = {
            "summary": f"موعد: {patient_name} - {service}",
            "description": f"رقم الجوال: {phone}\nالخدمة: {service}\nتم الحجز عبر بوت واتساب",
            "start": {"dateTime": start_dt.isoformat(), "timeZone": str(TIMEZONE)},
            "end": {"dateTime": end_dt.isoformat(), "timeZone": str(TIMEZONE)},
        }
        created = calendar_service.events().insert(calendarId=GOOGLE_CALENDAR_ID, body=event).execute()
        return created.get("id")
    except Exception as exc:
        logger.error(f"فشل إنشاء حدث Google Calendar: {exc}")
        return None


async def save_to_google_sheet(patient_name: str, patient_phone: str, service: str, appointment_dt: str):
    if not GOOGLE_SHEET_WEBHOOK_URL:
        return
    try:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            await client.post(
                GOOGLE_SHEET_WEBHOOK_URL,
                json={
                    "patient_name": patient_name,
                    "patient_phone": patient_phone,
                    "service": service,
                    "appointment_dt": appointment_dt,
                    "status": "مؤكد",
                },
            )
    except Exception as exc:
        logger.error(f"فشل حفظ الحجز في Google Sheet: {exc}")


# ---------------------------------------------------------------------------
# 4. إرسال رسائل واتساب (Meta Cloud API و Green-API)
# ---------------------------------------------------------------------------
async def send_whatsapp_text(to_phone: str, message: str):
    if not WHATSAPP_TOKEN or not WHATSAPP_PHONE_NUMBER_ID:
        logger.warning(f"[محاكاة إرسال واتساب] إلى {to_phone}: {message}")
        return

    url = f"https://graph.facebook.com/{WHATSAPP_API_VERSION}/{WHATSAPP_PHONE_NUMBER_ID}/messages"
    headers = {
        "Authorization": f"Bearer {WHATSAPP_TOKEN}",
        "Content-Type": "application/json",
    }
    payload = {
        "messaging_product": "whatsapp",
        "to": to_phone,
        "type": "text",
        "text": {"body": message},
    }
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(url, headers=headers, json=payload)
        if resp.status_code >= 400:
            logger.error(f"خطأ في إرسال رسالة واتساب: {resp.status_code} - {resp.text}")


async def send_whatsapp_template_reminder(
    to_phone: str,
    patient_name: str,
    service: str,
    appt_time_str: str,
    template_name: str = "appointment_reminder_ar",
):
    if not WHATSAPP_TOKEN or not WHATSAPP_PHONE_NUMBER_ID:
        logger.warning(
            f"[محاكاة تذكير قالب] إلى {to_phone}: مرحباً {patient_name}، نذكرك بموعدك ({service}) في {appt_time_str}"
        )
        return

    url = f"https://graph.facebook.com/{WHATSAPP_API_VERSION}/{WHATSAPP_PHONE_NUMBER_ID}/messages"
    headers = {
        "Authorization": f"Bearer {WHATSAPP_TOKEN}",
        "Content-Type": "application/json",
    }
    payload = {
        "messaging_product": "whatsapp",
        "to": to_phone,
        "type": "template",
        "template": {
            "name": template_name,
            "language": {"code": "ar"},
            "components": [
                {
                    "type": "body",
                    "parameters": [
                        {"type": "text", "text": patient_name},
                        {"type": "text", "text": service},
                        {"type": "text", "text": appt_time_str},
                    ],
                }
            ],
        },
    }
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(url, headers=headers, json=payload)
        if resp.status_code >= 400:
            logger.error(f"خطأ في إرسال قالب التذكير: {resp.status_code} - {resp.text}")


async def send_green_message(chat_id: str, message: str):
    if not GREEN_ID_INSTANCE or not GREEN_API_TOKEN:
        logger.error("بيانات Green-API غير مضافة في Environment Variables.")
        return
    url = f"{GREEN_API_URL.rstrip('/')}/waInstance{GREEN_ID_INSTANCE}/sendMessage/{GREEN_API_TOKEN}"
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(url, json={"chatId": chat_id, "message": message})
        if resp.status_code >= 400:
            logger.error(f"خطأ في إرسال رسالة Green-API: {resp.status_code} - {resp.text}")


# ---------------------------------------------------------------------------
# 5. محرك الذكاء الاصطناعي (Gemini API)
# ---------------------------------------------------------------------------
async def generate_ai_reply(user_message: str, history: list) -> dict:
    now_str = datetime.now(TIMEZONE).strftime("%Y-%m-%d %H:%M (%A)")
    if not GEMINI_API_KEY:
        return {
            "reply": f"حياك الله في {CLINIC_PROFILE['name']}! لتفعيل الرد الذكي أضف GEMINI_API_KEY في ملف الإعدادات.",
            "action": "none",
            "booking": None,
        }

    try:
        from google import genai
        from google.genai import types

        client = genai.Client(api_key=GEMINI_API_KEY)
        prompt_context = (
            f"التاريخ والوقت الحالي في العيادة: {now_str}\n"
            f"سجل المحادثة السابق:\n{json.dumps(history, ensure_ascii=False)}\n"
            f"رسالة المريض الجديدة: {user_message}"
        )
        response = client.models.generate_content(
            model=os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite"),
            contents=prompt_context,
            config=types.GenerateContentConfig(
                system_instruction=SYSTEM_PROMPT,
                response_mime_type="application/json",
                temperature=0.3,
            ),
        )
        return json.loads(response.text)
    except Exception as exc:
        logger.error(f"خطأ في استدعاء الذكاء الاصطناعي: {exc}")
        return {
            "reply": "أبشر، ثواني بس وأحولك لموظف الاستقبال يخدمك بشكل أسرع.",
            "action": "handoff",
            "booking": None,
        }


# ---------------------------------------------------------------------------
# 6. نظام التذكيرات التلقائية (APScheduler)
# ---------------------------------------------------------------------------
async def check_and_send_reminders():
    now = datetime.now(TIMEZONE)
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            """
            SELECT id, patient_phone, patient_name, service, appointment_dt, reminded_24h, reminded_2h
            FROM appointments
            WHERE status = 'confirmed'
            """
        ).fetchall()

        for row in rows:
            appt_id, phone, name, service, dt_str, r24, r2 = row
            appt_dt = datetime.fromisoformat(dt_str)
            if appt_dt.tzinfo is None:
                appt_dt = appt_dt.replace(tzinfo=TIMEZONE)

            diff_hours = (appt_dt - now).total_seconds() / 3600.0
            formatted_time = appt_dt.strftime("%Y-%m-%d الساعة %I:%M %p")

            if not r24 and 23.0 <= diff_hours <= 24.5:
                if GREEN_ID_INSTANCE and GREEN_API_TOKEN:
                    await send_green_message(
                        f"{phone}@c.us",
                        f"مرحباً {name}، نذكرك بموعدك القادم في {CLINIC_PROFILE['name']} ({service}) بتاريخ {formatted_time}. نتشرف بخدمتك!",
                    )
                else:
                    await send_whatsapp_template_reminder(phone, name, service, formatted_time)
                conn.execute("UPDATE appointments SET reminded_24h = 1 WHERE id = ?", (appt_id,))
                conn.commit()
                logger.info(f"تم إرسال تذكير 24 ساعة للموعد #{appt_id}")

            elif not r2 and 1.5 <= diff_hours <= 2.25:
                msg = (
                    f"هلا {name}، نذكرك بموعدك اليوم في {CLINIC_PROFILE['name']} "
                    f"({service}) الساعة {appt_dt.strftime('%I:%M %p')}. ننتظرك بالسلامة!"
                )
                if GREEN_ID_INSTANCE and GREEN_API_TOKEN:
                    await send_green_message(f"{phone}@c.us", msg)
                else:
                    await send_whatsapp_text(phone, msg)
                conn.execute("UPDATE appointments SET reminded_2h = 1 WHERE id = ?", (appt_id,))
                conn.commit()
                logger.info(f"تم إرسال تذكير ساعتين للموعد #{appt_id}")


# ---------------------------------------------------------------------------
# 7. تطبيق FastAPI ومسارات Webhook
# ---------------------------------------------------------------------------
app = FastAPI(title="Gulf Clinic WhatsApp Bot")
scheduler = AsyncIOScheduler(timezone=TIMEZONE)


@app.on_event("startup")
async def on_startup():
    init_db()
    scheduler.add_job(check_and_send_reminders, "interval", minutes=15, id="reminder_job")
    scheduler.start()
    logger.info("تم تشغيل بوت العيادة ومجدول التذكيرات بنجاح.")


@app.on_event("shutdown")
async def on_shutdown():
    scheduler.shutdown(wait=False)


@app.get("/webhook")
async def verify_webhook(request: Request):
    params = request.query_params
    mode = params.get("hub.mode")
    token = params.get("hub.verify_token")
    challenge = params.get("hub.challenge")

    if mode == "subscribe" and token == WEBHOOK_VERIFY_TOKEN:
        return Response(content=challenge, media_type="text/plain")
    raise HTTPException(status_code=403, detail="Verification token mismatch")


@app.post("/webhook")
async def receive_message(request: Request):
    body = await request.json()
    try:
        entry = body["entry"][0]["changes"][0]["value"]
        messages = entry.get("messages")
        if not messages:
            return {"status": "ignored"}

        msg = messages[0]
        from_phone = msg["from"]
        if msg.get("type") != "text":
            await send_whatsapp_text(from_phone, "حياك الله! حالياً أستقبل الرسائل النصية فقط، تفضل اكتب استفسارك.")
            return {"status": "non_text"}

        user_text = msg["text"]["body"].strip()
    except (KeyError, IndexError):
        return {"status": "ignored"}

    handoff_active, history = get_conversation(from_phone)
    if handoff_active:
        return {"status": "handoff_active"}

    ai_result = await generate_ai_reply(user_text, history)
    reply_text = ai_result.get("reply", "حياك الله، كيف أقدر أساعدك؟")
    action = ai_result.get("action", "none")
    booking = ai_result.get("booking")

    if action == "book" and isinstance(booking, dict):
        try:
            start_dt = datetime.fromisoformat(booking["datetime_iso"])
            if start_dt.tzinfo is None:
                start_dt = start_dt.replace(tzinfo=TIMEZONE)
            cal_id = create_google_calendar_event(
                booking["patient_name"], from_phone, booking["service"], start_dt
            )
            with sqlite3.connect(DB_PATH) as conn:
                conn.execute(
                    """
                    INSERT INTO appointments (patient_phone, patient_name, service, appointment_dt, calendar_event_id)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (from_phone, booking["patient_name"], booking["service"], start_dt.isoformat(), cal_id),
                )
                conn.commit()
            await save_to_google_sheet(
                booking["patient_name"], from_phone, booking["service"], start_dt.strftime("%Y-%m-%d %I:%M %p")
            )
        except Exception as exc:
            logger.error(f"تعذر إتمام الحجز: {exc}")
            reply_text = "المعذرة، صار خطأ بسيط في تسجيل الموعد. ممكن تأكد لي التاريخ والوقت مرة ثانية؟"

    elif action == "handoff":
        if RECEPTION_ALERT_PHONE:
            await send_whatsapp_text(
                RECEPTION_ALERT_PHONE,
                f"تنبيه تحويل محادثة: المريض ({from_phone}) يحتاج متابعة من الاستقبال.\nآخر رسالة: {user_text}",
            )
        history.append({"role": "user", "text": user_text})
        history.append({"role": "assistant", "text": reply_text})
        save_conversation(from_phone, history, handoff=True)
        await send_whatsapp_text(from_phone, reply_text)
        return {"status": "handed_off"}

    history.append({"role": "user", "text": user_text})
    history.append({"role": "assistant", "text": reply_text})
    save_conversation(from_phone, history, handoff=False)
    await send_whatsapp_text(from_phone, reply_text)
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# 8. مسار Twilio WhatsApp Sandbox
# ---------------------------------------------------------------------------
@app.post("/twilio-webhook")
async def receive_twilio_message(request: Request):
    from urllib.parse import parse_qs
    from xml.sax.saxutils import escape

    raw_body = (await request.body()).decode("utf-8")
    form = parse_qs(raw_body)
    from_phone = form.get("From", [""])[0].replace("whatsapp:", "").strip()
    user_text = form.get("Body", [""])[0].strip()

    if not from_phone or not user_text:
        return Response(content="<Response></Response>", media_type="application/xml")

    handoff_active, history = get_conversation(from_phone)
    if handoff_active:
        return Response(content="<Response></Response>", media_type="application/xml")

    ai_result = await generate_ai_reply(user_text, history)
    reply_text = ai_result.get("reply", "حياك الله، كيف أقدر أساعدك؟")
    action = ai_result.get("action", "none")
    booking = ai_result.get("booking")

    if action == "book" and isinstance(booking, dict):
        try:
            start_dt = datetime.fromisoformat(booking["datetime_iso"])
            if start_dt.tzinfo is None:
                start_dt = start_dt.replace(tzinfo=TIMEZONE)
            cal_id = create_google_calendar_event(
                booking["patient_name"], from_phone, booking["service"], start_dt
            )
            with sqlite3.connect(DB_PATH) as conn:
                conn.execute(
                    """
                    INSERT INTO appointments (patient_phone, patient_name, service, appointment_dt, calendar_event_id)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (from_phone, booking["patient_name"], booking["service"], start_dt.isoformat(), cal_id),
                )
                conn.commit()
            await save_to_google_sheet(
                booking["patient_name"], from_phone, booking["service"], start_dt.strftime("%Y-%m-%d %I:%M %p")
            )
        except Exception as exc:
            logger.error(f"تعذر إتمام الحجز عبر Twilio: {exc}")
            reply_text = "المعذرة، صار خطأ بسيط في تسجيل الموعد. ممكن تأكد لي التاريخ والوقت مرة ثانية؟"

    history.append({"role": "user", "text": user_text})
    history.append({"role": "assistant", "text": reply_text})
    save_conversation(from_phone, history, handoff=(action == "handoff"))

    twiml = f"<Response><Message>{escape(reply_text)}</Message></Response>"
    return Response(content=twiml, media_type="application/xml")


# ---------------------------------------------------------------------------
# 9. مسار Green-API (الربط المباشر بواتساب)
# ---------------------------------------------------------------------------
@app.post("/green-webhook")
async def receive_green_message(request: Request):
    body = await request.json()
    if body.get("typeWebhook") != "incomingMessageReceived":
        return {"status": "ignored"}

    sender_data = body.get("senderData", {})
    chat_id = sender_data.get("chatId", "")
    if not chat_id.endswith("@c.us"):
        return {"status": "ignored_group"}

    msg_data = body.get("messageData", {})
    msg_type = msg_data.get("typeMessage")
    if msg_type == "textMessage":
        user_text = msg_data.get("textMessageData", {}).get("textMessage", "").strip()
    elif msg_type == "extendedTextMessage":
        user_text = msg_data.get("extendedTextMessageData", {}).get("text", "").strip()
    else:
        await send_green_message(chat_id, "حياك الله! حالياً أستقبل الرسائل النصية فقط، تفضل اكتب استفسارك.")
        return {"status": "non_text"}

    if not user_text:
        return {"status": "empty"}

    from_phone = chat_id.replace("@c.us", "")
    handoff_active, history = get_conversation(from_phone)
    if handoff_active:
        return {"status": "handoff_active"}

    ai_result = await generate_ai_reply(user_text, history)
    reply_text = ai_result.get("reply", "حياك الله، كيف أقدر أساعدك؟")
    action = ai_result.get("action", "none")
    booking = ai_result.get("booking")

    if action == "book" and isinstance(booking, dict):
        try:
            start_dt = datetime.fromisoformat(booking["datetime_iso"])
            if start_dt.tzinfo is None:
                start_dt = start_dt.replace(tzinfo=TIMEZONE)
            cal_id = create_google_calendar_event(
                booking["patient_name"], from_phone, booking["service"], start_dt
            )
            with sqlite3.connect(DB_PATH) as conn:
                conn.execute(
                    """
                    INSERT INTO appointments (patient_phone, patient_name, service, appointment_dt, calendar_event_id)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (from_phone, booking["patient_name"], booking["service"], start_dt.isoformat(), cal_id),
                )
                conn.commit()
            await save_to_google_sheet(
                booking["patient_name"], from_phone, booking["service"], start_dt.strftime("%Y-%m-%d %I:%M %p")
            )
        except Exception as exc:
            logger.error(f"تعذر إتمام الحجز عبر Green-API: {exc}")
            reply_text = "المعذرة، صار خطأ بسيط في تسجيل الموعد. ممكن تأكد لي التاريخ والوقت مرة ثانية؟"

    elif action == "handoff" and RECEPTION_ALERT_PHONE:
        await send_green_message(
            f"{RECEPTION_ALERT_PHONE}@c.us",
            f"تنبيه تحويل محادثة: المريض ({from_phone}) يحتاج متابعة من الاستقبال.\nآخر رسالة: {user_text}",
        )

    history.append({"role": "user", "text": user_text})
    history.append({"role": "assistant", "text": reply_text})
    save_conversation(from_phone, history, handoff=(action == "handoff"))
    await send_green_message(chat_id, reply_text)
    return {"status": "ok"}
