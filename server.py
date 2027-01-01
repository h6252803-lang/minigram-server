import json
import sqlite3
import uuid
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Set

from fastapi import FastAPI, File, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent
INDEX_FILE = BASE_DIR / "index.html"
UPLOAD_DIR = BASE_DIR / "uploads"
UPLOAD_DIR.mkdir(exist_ok=True)

MAX_IMAGE_BYTES = 10 * 1024 * 1024   # 10 MB
MAX_VIDEO_BYTES = 30 * 1024 * 1024   # 30 MB
MAX_AUDIO_BYTES = 15 * 1024 * 1024   # 15 MB

ALLOWED_IMAGE_EXT = {".jpg", ".jpeg", ".png", ".webp", ".gif"}
ALLOWED_VIDEO_EXT = {".mp4", ".webm", ".mov", ".m4v", ".3gp"}
ALLOWED_AUDIO_EXT = {".webm", ".m4a", ".mp3", ".ogg", ".wav"}

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
app.mount("/uploads", StaticFiles(directory=str(UPLOAD_DIR)), name="uploads")

conn = sqlite3.connect("messages.db", check_same_thread=False)
conn.execute(
    """
    CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        sender TEXT,
        recipient TEXT,
        sender_name TEXT,
        text TEXT,
        audio_url TEXT,
        media_url TEXT,
        media_type TEXT,
        status TEXT DEFAULT 'sent',
        created_at TEXT
    )
    """
)
conn.commit()

cols = [r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()]
if "audio_url" not in cols:
    conn.execute("ALTER TABLE messages ADD COLUMN audio_url TEXT")
    conn.commit()
if "media_url" not in cols:
    conn.execute("ALTER TABLE messages ADD COLUMN media_url TEXT")
    conn.commit()
if "media_type" not in cols:
    conn.execute("ALTER TABLE messages ADD COLUMN media_type TEXT")
    conn.commit()
if "status" not in cols:
    conn.execute("ALTER TABLE messages ADD COLUMN status TEXT DEFAULT 'sent'")
    conn.commit()

rooms: Dict[str, Set[WebSocket]] = {}


def digits(phone: str) -> str:
    return "".join(ch for ch in phone if ch.isdigit())


async def send_to_phone(target: str, payload: dict):
    raw = json.dumps(payload)
    for sock in list(rooms.get(target, set())):
        try:
            await sock.send_text(raw)
        except Exception:
            rooms[target].discard(sock)


@app.get("/")
def home():
    if INDEX_FILE.exists():
        return FileResponse(INDEX_FILE)
    return HTMLResponse("<h3>index.html topilmadi.</h3>", status_code=404)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/upload-audio")
async def upload_audio(file: UploadFile = File(...)):
    ext = (Path(file.filename or "voice.webm").suffix or ".webm").lower()
    if ext not in ALLOWED_AUDIO_EXT:
        ext = ".webm"
    data = await file.read()
    if len(data) > MAX_AUDIO_BYTES:
        raise HTTPException(status_code=413, detail="Audio fayl juda katta")
    filename = f"{uuid.uuid4().hex}{ext}"
    (UPLOAD_DIR / filename).write_bytes(data)
    return {"ok": True, "url": f"/uploads/{filename}"}


@app.post("/upload-media")
async def upload_media(file: UploadFile = File(...)):
    content_type = (file.content_type or "").lower()
    ext = (Path(file.filename or "").suffix or "").lower()

    if content_type.startswith("image/") or ext in ALLOWED_IMAGE_EXT:
        media_type = "image"
        max_bytes = MAX_IMAGE_BYTES
        if ext not in ALLOWED_IMAGE_EXT:
            ext = ".jpg"
    elif content_type.startswith("video/") or ext in ALLOWED_VIDEO_EXT:
        media_type = "video"
        max_bytes = MAX_VIDEO_BYTES
        if ext not in ALLOWED_VIDEO_EXT:
            ext = ".mp4"
    else:
        raise HTTPException(status_code=400, detail="Faqat rasm yoki video yuklash mumkin")

    data = await file.read()
    if not data:
        raise HTTPException(status_code=400, detail="Fayl bo'sh")
    if len(data) > max_bytes:
        limit_mb = max_bytes // (1024 * 1024)
        raise HTTPException(status_code=413, detail=f"Fayl hajmi {limit_mb} MB dan oshmasin")

    filename = f"{uuid.uuid4().hex}{ext}"
    (UPLOAD_DIR / filename).write_bytes(data)
    return {"ok": True, "url": f"/uploads/{filename}", "media_type": media_type}


@app.get("/history/{my_phone}/{peer_phone}")
def get_history(my_phone: str, peer_phone: str):
    me, peer = digits(my_phone), digits(peer_phone)
    cur = conn.cursor()
    rows = cur.execute(
        """
        SELECT
            id, sender, recipient, sender_name, text,
            COALESCE(audio_url, ''),
            COALESCE(media_url, ''),
            COALESCE(media_type, ''),
            COALESCE(status, 'sent'),
            created_at
        FROM messages
        WHERE (sender = ? AND recipient = ?) OR (sender = ? AND recipient = ?)
        ORDER BY id ASC
        LIMIT 100
        """,
        (me, peer, peer, me),
    ).fetchall()
    return [
        {
            "id": r[0],
            "from": r[1],
            "to": r[2],
            "fromName": r[3],
            "text": r[4],
            "audio_url": r[5],
            "media_url": r[6],
            "media_type": r[7],
            "status": r[8],
            "time": r[9],
        }
        for r in rows
    ]


@app.websocket("/ws/{phone}")
async def ws_endpoint(websocket: WebSocket, phone: str):
    await websocket.accept()
    me = digits(phone)
    rooms.setdefault(me, set()).add(websocket)
    try:
        while True:
            raw = await websocket.receive_text()
            data = json.loads(raw)
            msg_type = data.get("type", "message")

            if msg_type == "read":
                peer = digits(str(data.get("peer", "")))
                msg_ids: List[int] = [int(x) for x in data.get("ids", []) if str(x).isdigit()]
                cur = conn.cursor()
                if msg_ids:
                    placeholders = ",".join("?" for _ in msg_ids)
                    cur.execute(
                        f"""
                        UPDATE messages
                        SET status = 'read'
                        WHERE sender = ? AND recipient = ? AND id IN ({placeholders})
                        """,
                        (peer, me, *msg_ids),
                    )
                else:
                    cur.execute(
                        """
                        UPDATE messages
                        SET status = 'read'
                        WHERE sender = ? AND recipient = ? AND status != 'read'
                        """,
                        (peer, me),
                    )
                conn.commit()
                payload = {"type": "status", "status": "read", "by": me, "ids": msg_ids}
                await send_to_phone(peer, payload)
                await send_to_phone(me, payload)
                continue

            to_phone = digits(str(data.get("to", "")))
            now = data.get("time") or datetime.utcnow().isoformat()
            sender_name = str(data.get("fromName", me))
            text = str(data.get("text", "")).strip()
            audio_url = str(data.get("audio_url", "")).strip()
            media_url = str(data.get("media_url", "")).strip()
            media_type = str(data.get("media_type", "")).strip()

            if not text and not audio_url and not media_url:
                continue

            initial_status = "delivered" if rooms.get(to_phone) else "sent"

            cur = conn.cursor()
            cur.execute(
                """
                INSERT INTO messages (
                    sender, recipient, sender_name, text, audio_url, media_url, media_type, status, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (me, to_phone, sender_name, text, audio_url, media_url, media_type, initial_status, now),
            )
            conn.commit()
            msg_id = cur.lastrowid

            payload = {
                "type": "message",
                "id": msg_id,
                "from": me,
                "fromName": sender_name,
                "to": to_phone,
                "text": text,
                "audio_url": audio_url,
                "media_url": media_url,
                "media_type": media_type,
                "status": initial_status,
                "time": now,
            }
            await send_to_phone(to_phone, payload)
            await send_to_phone(me, payload)
    except WebSocketDisconnect:
        rooms.get(me, set()).discard(websocket)
