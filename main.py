import os
import json
import time
import uuid
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, date, timedelta
from typing import Optional, Dict, Any, List

import asyncpg
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")

# Strip sslmode param and use ssl="require"
def get_clean_db_url(url: str) -> str:
    if "?sslmode=require" in url:
        url = url.replace("?sslmode=require", "")
    elif "&sslmode=require" in url:
        url = url.replace("&sslmode=require", "")
    return url

db_pool: Optional[asyncpg.Pool] = None

SEED_BUSINESSES = [
    {
        "name": "Spice Garden Restaurant",
        "type": "restaurant",
        "description": "Authentic Indian cuisine with a warm ambiance, serving traditional recipes passed down through generations.",
        "address": "42 MG Road, Bangalore, Karnataka 560001",
        "phone": "+91-80-4567-8901",
        "hours": "Mon-Sun 11am-10pm",
        "faqs": [
            {"q": "Do you have vegetarian options?", "a": "Yes, we have an extensive vegetarian menu with over 40 dishes."},
            {"q": "Do you offer delivery?", "a": "Yes, we deliver within 5km radius. Order via our app or call us."},
            {"q": "What is your most popular dish?", "a": "Our Butter Chicken is the most loved dish by our customers."},
            {"q": "Do I need a reservation?", "a": "Reservations recommended for groups of 4 or more. Walk-ins welcome for smaller groups."}
        ]
    },
    {
        "name": "Dr. Sharma Dental Clinic",
        "type": "clinic",
        "description": "Modern dental clinic providing comprehensive oral healthcare with state-of-the-art equipment and a gentle approach.",
        "address": "15 Residency Road, Bangalore, Karnataka 560025",
        "phone": "+91-80-2233-4455",
        "hours": "Mon-Sat 9am-7pm",
        "faqs": [
            {"q": "Do you accept walk-ins?", "a": "Walk-ins are accepted for dental emergencies. Regular appointments recommended for routine care."},
            {"q": "What is the consultation fee?", "a": "Initial consultation is ₹500. Specialized consultations may vary."},
            {"q": "Do you handle dental emergencies?", "a": "Yes, we prioritize emergency dental cases. Call us immediately for tooth pain or injury."},
            {"q": "What treatments do you offer?", "a": "We offer cleaning, fillings, root canals, crowns, implants, whitening, and orthodontics."}
        ]
    },
    {
        "name": "Glam Studio Salon",
        "type": "salon",
        "description": "Premium unisex salon offering the latest hairstyles, color treatments, skincare, and bridal packages.",
        "address": "8 Indiranagar 100ft Road, Bangalore, Karnataka 560038",
        "phone": "+91-80-6677-8899",
        "hours": "Tue-Sun 10am-8pm",
        "faqs": [
            {"q": "Do you accept walk-ins?", "a": "Walk-ins are welcome subject to stylist availability. Booking in advance is recommended."},
            {"q": "How much does hair coloring cost?", "a": "Hair coloring starts from ₹1500 depending on hair length and technique."},
            {"q": "Do you offer bridal packages?", "a": "Yes! Our bridal packages start from ₹15,000 and include trial sessions."},
            {"q": "What are your popular services?", "a": "Keratin treatment, balayage, haircuts, facials, and nail art are our bestsellers."}
        ]
    },
    {
        "name": "TechFix Mobile Repair",
        "type": "retail",
        "description": "Expert mobile phone and tablet repair shop with fast turnaround and genuine spare parts.",
        "address": "22 Commercial Street, Bangalore, Karnataka 560001",
        "phone": "+91-80-9988-7766",
        "hours": "Mon-Sat 10am-8pm",
        "faqs": [
            {"q": "How long does screen repair take?", "a": "Most screen repairs are done in 30-60 minutes while you wait."},
            {"q": "Do you provide warranty?", "a": "Yes, all repairs come with a 90-day warranty on parts and labor."},
            {"q": "How much does iPhone screen repair cost?", "a": "iPhone screen repair ranges from ₹2500 to ₹8000 depending on the model."},
            {"q": "Do you fix all phone brands?", "a": "Yes, we repair all major brands: iPhone, Samsung, OnePlus, Xiaomi, Oppo, and more."}
        ]
    }
]

async def init_db(pool: asyncpg.Pool):
    async with pool.acquire() as conn:
        await conn.execute("CREATE SCHEMA IF NOT EXISTS localvox")
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS localvox.businesses (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                type TEXT NOT NULL DEFAULT 'other',
                description TEXT,
                address TEXT,
                phone TEXT,
                hours TEXT,
                faqs JSONB DEFAULT '[]',
                status TEXT DEFAULT 'active',
                created_at TIMESTAMPTZ DEFAULT NOW()
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS localvox.conversations (
                id SERIAL PRIMARY KEY,
                business_id INT REFERENCES localvox.businesses(id),
                session_id UUID NOT NULL,
                messages JSONB DEFAULT '[]',
                summary TEXT,
                created_at TIMESTAMPTZ DEFAULT NOW()
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS localvox.voice_queries (
                id SERIAL PRIMARY KEY,
                business_id INT REFERENCES localvox.businesses(id),
                query TEXT,
                response TEXT,
                intent TEXT DEFAULT 'other',
                response_time_ms INT,
                created_at TIMESTAMPTZ DEFAULT NOW()
            )
        """)
        # Seed businesses if empty
        count = await conn.fetchval("SELECT COUNT(*) FROM localvox.businesses")
        if count == 0:
            for biz in SEED_BUSINESSES:
                await conn.execute("""
                    INSERT INTO localvox.businesses (name, type, description, address, phone, hours, faqs)
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                """, biz["name"], biz["type"], biz["description"],
                    biz["address"], biz["phone"], biz["hours"],
                    json.dumps(biz["faqs"]))
            print(f"Seeded {len(SEED_BUSINESSES)} businesses")

@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_pool
    clean_url = get_clean_db_url(DATABASE_URL)
    db_pool = await asyncpg.create_pool(clean_url, ssl="require", min_size=1, max_size=10)
    await init_db(db_pool)
    print("Database initialized")
    yield
    await db_pool.close()

app = FastAPI(title="LocalVox API", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

def detect_intent(text: str) -> str:
    text = text.lower()
    if any(w in text for w in ["book", "reserv", "appoint", "schedul", "slot"]):
        return "booking"
    if any(w in text for w in ["hour", "open", "close", "time", "when", "timing"]):
        return "hours"
    if any(w in text for w in ["menu", "food", "dish", "eat", "meal", "item", "price", "cost", "fee", "rate", "charge"]):
        return "menu"
    if any(w in text for w in ["hello", "hi ", "hey", "good morning", "good afternoon", "good evening", "greet"]):
        return "greeting"
    if any(w in text for w in ["faq", "question", "how", "what", "do you", "can you", "offer", "servic"]):
        return "faq"
    return "other"

def format_faqs(faqs: list) -> str:
    if not faqs:
        return "No FAQs available."
    lines = []
    for faq in faqs:
        if isinstance(faq, dict):
            q = faq.get("q", "")
            a = faq.get("a", "")
            lines.append(f"Q: {q} A: {a}")
    return " | ".join(lines) if lines else "No FAQs available."

async def call_gemini(prompt: str) -> Optional[str]:
    if not GEMINI_API_KEY:
        return None
    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key={GEMINI_API_KEY}"
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"maxOutputTokens": 256, "temperature": 0.7}
    }
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(url, json=payload)
            if resp.status_code == 200:
                data = resp.json()
                return data["candidates"][0]["content"]["parts"][0]["text"].strip()
    except Exception as e:
        print(f"Gemini error: {e}")
    return None

async def call_openrouter(prompt: str) -> Optional[str]:
    if not OPENROUTER_API_KEY:
        return None
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(
                "https://openrouter.ai/api/v1/chat/completions",
                headers={
                    "Authorization": f"Bearer {OPENROUTER_API_KEY}",
                    "Content-Type": "application/json"
                },
                json={
                    "model": "anthropic/claude-3-haiku",
                    "messages": [{"role": "user", "content": prompt}],
                    "max_tokens": 256
                }
            )
            if resp.status_code == 200:
                data = resp.json()
                return data["choices"][0]["message"]["content"].strip()
    except Exception as e:
        print(f"OpenRouter error: {e}")
    return None

def mock_response(business_name: str, message: str) -> str:
    intent = detect_intent(message)
    if intent == "hours":
        return f"Thank you for contacting {business_name}! Please check our website or call us directly for our current operating hours."
    if intent == "booking":
        return f"Thank you for your interest in booking at {business_name}! Please share your preferred date and time, and we'll confirm availability shortly."
    if intent == "greeting":
        return f"Hello! Welcome to {business_name}. How can I assist you today?"
    return f"Thank you for contacting {business_name}. Our team will be happy to help you. Please feel free to call us or visit during business hours."

# Models
class BusinessCreate(BaseModel):
    name: str
    type: str = "other"
    description: Optional[str] = None
    address: Optional[str] = None
    phone: Optional[str] = None
    hours: Optional[str] = None
    faqs: Optional[list] = []

class BusinessUpdate(BaseModel):
    name: Optional[str] = None
    type: Optional[str] = None
    description: Optional[str] = None
    address: Optional[str] = None
    phone: Optional[str] = None
    hours: Optional[str] = None
    faqs: Optional[list] = None
    status: Optional[str] = None

class ChatRequest(BaseModel):
    business_id: int
    session_id: Optional[str] = None
    message: str

# Endpoints
@app.get("/health")
async def health():
    return {"status": "ok", "service": "LocalVox API", "version": "1.0.0", "timestamp": datetime.utcnow().isoformat()}

@app.post("/api/businesses")
async def create_business(data: BusinessCreate):
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("""
            INSERT INTO localvox.businesses (name, type, description, address, phone, hours, faqs)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING *
        """, data.name, data.type, data.description, data.address, data.phone, data.hours, json.dumps(data.faqs or []))
        return dict(row)

@app.get("/api/businesses")
async def list_businesses():
    async with db_pool.acquire() as conn:
        rows = await conn.fetch("SELECT * FROM localvox.businesses ORDER BY created_at DESC")
        result = []
        for row in rows:
            r = dict(row)
            if isinstance(r.get("faqs"), str):
                r["faqs"] = json.loads(r["faqs"])
            result.append(r)
        return result

@app.get("/api/businesses/{business_id}")
async def get_business(business_id: int):
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM localvox.businesses WHERE id = $1", business_id)
        if not row:
            raise HTTPException(status_code=404, detail="Business not found")
        r = dict(row)
        if isinstance(r.get("faqs"), str):
            r["faqs"] = json.loads(r["faqs"])
        # Recent conversations
        convs = await conn.fetch("""
            SELECT * FROM localvox.conversations WHERE business_id = $1 ORDER BY created_at DESC LIMIT 5
        """, business_id)
        r["recent_conversations"] = []
        for c in convs:
            cd = dict(c)
            if isinstance(cd.get("messages"), str):
                cd["messages"] = json.loads(cd["messages"])
            r["recent_conversations"].append(cd)
        return r

@app.put("/api/businesses/{business_id}")
async def update_business(business_id: int, data: BusinessUpdate):
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM localvox.businesses WHERE id = $1", business_id)
        if not row:
            raise HTTPException(status_code=404, detail="Business not found")
        updates = {}
        if data.name is not None:
            updates["name"] = data.name
        if data.type is not None:
            updates["type"] = data.type
        if data.description is not None:
            updates["description"] = data.description
        if data.address is not None:
            updates["address"] = data.address
        if data.phone is not None:
            updates["phone"] = data.phone
        if data.hours is not None:
            updates["hours"] = data.hours
        if data.faqs is not None:
            updates["faqs"] = json.dumps(data.faqs)
        if data.status is not None:
            updates["status"] = data.status
        if not updates:
            r = dict(row)
            if isinstance(r.get("faqs"), str):
                r["faqs"] = json.loads(r["faqs"])
            return r
        set_clauses = ", ".join([f"{k} = ${i+2}" for i, k in enumerate(updates.keys())])
        values = list(updates.values())
        updated = await conn.fetchrow(
            f"UPDATE localvox.businesses SET {set_clauses} WHERE id = $1 RETURNING *",
            business_id, *values
        )
        r = dict(updated)
        if isinstance(r.get("faqs"), str):
            r["faqs"] = json.loads(r["faqs"])
        return r

@app.post("/api/chat")
async def chat(req: ChatRequest):
    start_time = time.time()
    async with db_pool.acquire() as conn:
        biz = await conn.fetchrow("SELECT * FROM localvox.businesses WHERE id = $1", req.business_id)
        if not biz:
            raise HTTPException(status_code=404, detail="Business not found")
        biz_dict = dict(biz)
        faqs_raw = biz_dict.get("faqs", [])
        if isinstance(faqs_raw, str):
            faqs_raw = json.loads(faqs_raw)
        faqs_formatted = format_faqs(faqs_raw)
        prompt = (
            f"You are the AI receptionist for {biz_dict['name']}, a {biz_dict['type']} "
            f"at {biz_dict.get('address', 'our location')}. "
            f"Hours: {biz_dict.get('hours', 'Please call us for hours')}. "
            f"About: {biz_dict.get('description', '')}. "
            f"FAQs: {faqs_formatted}. "
            f"Customer: {req.message}. "
            f"Reply naturally in 2-3 sentences. For bookings ask preferred time. "
            f"If unknown say team will follow up. Reply ONLY with response text."
        )
        # Fallback chain
        ai_response = await call_gemini(prompt)
        if not ai_response:
            ai_response = await call_openrouter(prompt)
        if not ai_response:
            ai_response = mock_response(biz_dict["name"], req.message)
        elapsed_ms = int((time.time() - start_time) * 1000)
        intent = detect_intent(req.message + " " + ai_response)
        # Log voice query
        await conn.execute("""
            INSERT INTO localvox.voice_queries (business_id, query, response, intent, response_time_ms)
            VALUES ($1, $2, $3, $4, $5)
        """, req.business_id, req.message, ai_response, intent, elapsed_ms)
        # Upsert conversation
        session_id = req.session_id or str(uuid.uuid4())
        session_uuid = uuid.UUID(session_id) if isinstance(session_id, str) else session_id
        existing = await conn.fetchrow(
            "SELECT * FROM localvox.conversations WHERE session_id = $1", session_uuid
        )
        if existing:
            msgs = existing["messages"]
            if isinstance(msgs, str):
                msgs = json.loads(msgs)
            msgs.append({"role": "user", "content": req.message, "ts": datetime.utcnow().isoformat()})
            msgs.append({"role": "assistant", "content": ai_response, "ts": datetime.utcnow().isoformat()})
            await conn.execute(
                "UPDATE localvox.conversations SET messages = $1 WHERE session_id = $2",
                json.dumps(msgs), session_uuid
            )
        else:
            msgs = [
                {"role": "user", "content": req.message, "ts": datetime.utcnow().isoformat()},
                {"role": "assistant", "content": ai_response, "ts": datetime.utcnow().isoformat()}
            ]
            await conn.execute("""
                INSERT INTO localvox.conversations (business_id, session_id, messages)
                VALUES ($1, $2, $3)
            """, req.business_id, session_uuid, json.dumps(msgs))
        return {
            "response": ai_response,
            "intent": intent,
            "session_id": str(session_uuid),
            "response_time_ms": elapsed_ms
        }

@app.get("/api/businesses/{business_id}/conversations")
async def get_conversations(business_id: int):
    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM localvox.conversations WHERE business_id = $1 ORDER BY created_at DESC LIMIT 20",
            business_id
        )
        result = []
        for row in rows:
            r = dict(row)
            if isinstance(r.get("messages"), str):
                r["messages"] = json.loads(r["messages"])
            result.append(r)
        return result

@app.get("/api/stats")
async def get_stats():
    async with db_pool.acquire() as conn:
        total_businesses = await conn.fetchval("SELECT COUNT(*) FROM localvox.businesses WHERE status = 'active'")
        total_queries = await conn.fetchval("SELECT COUNT(*) FROM localvox.voice_queries")
        today = date.today()
        queries_today = await conn.fetchval(
            "SELECT COUNT(*) FROM localvox.voice_queries WHERE created_at::date = $1", today
        )
        avg_resp = await conn.fetchval(
            "SELECT AVG(response_time_ms) FROM localvox.voice_queries WHERE response_time_ms IS NOT NULL"
        )
        avg_response_time_ms = round(float(avg_resp), 1) if avg_resp else 0
        # Intent distribution
        intent_rows = await conn.fetch(
            "SELECT intent, COUNT(*) as cnt FROM localvox.voice_queries GROUP BY intent"
        )
        intent_distribution = {row["intent"]: row["cnt"] for row in intent_rows}
        # Queries by day last 7 days
        queries_by_day = []
        for i in range(6, -1, -1):
            d = today - timedelta(days=i)
            cnt = await conn.fetchval(
                "SELECT COUNT(*) FROM localvox.voice_queries WHERE created_at::date = $1", d
            )
            queries_by_day.append({"date": d.isoformat(), "count": int(cnt)})
        return {
            "total_businesses": int(total_businesses),
            "total_queries": int(total_queries),
            "queries_today": int(queries_today),
            "avg_response_time_ms": avg_response_time_ms,
            "intent_distribution": intent_distribution,
            "queries_by_day": queries_by_day
        }
