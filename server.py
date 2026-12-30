import json
import sqlite3
import uuid
from datetime import datetime
from pathlib import Path
from typing import Dict, Set

from fastapi import Body, FastAPI, File, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent
INDEX_FILE = BASE_DIR / "index.html"
UPLOAD_DIR = BASE_DIR / "uploads"
UPLOAD_DIR.mkdir(exist_ok=True)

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
        created_at TEXT
    )
    """
)
conn.commit()

# Eski jadvalda audio_url bo'lmasa, xavfsiz qo'shib qo'yamiz
cols = [r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()]
if "audio_url" not in cols:
    conn.execute("ALTER TABLE messages ADD COLUMN audio_url TEXT")
    conn.commit()

rooms: Dict[str, Set[WebSocket]] = {}


def digits(phone: str) -> str:
    return "".join(ch for ch in phone if ch.isdigit())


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
    ext = Path(file.filename or "voice.webm").suffix or ".webm"
    filename = f"{uuid.uuid4().hex}{ext}"
    out_path = UPLOAD_DIR / filename
    out_path.write_bytes(await file.read())
    return {"ok": True, "url": f"/uploads/{filename}"}


@app.get("/history/{my_phone}/{peer_phone}")
def get_history(my_phone: str, peer_phone: str):
    me, peer = digits(my_phone), digits(peer_phone)
    cur = conn.cursor()
    rows = cur.execute(
        """
        SELECT sender, recipient, sender_name, text, COALESCE(audio_url, ''), created_at
        FROM messages
        WHERE (sender = ? AND recipient = ?) OR (sender = ? AND recipient = ?)
        ORDER BY id ASC
        LIMIT 100
        """,
        (me, peer, peer, me),
    ).fetchall()
    return [
        {
            "from": r[0],
            "to": r[1],
            "fromName": r[2],
            "text": r[3],
            "audio_url": r[4],
            "time": r[5],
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
            to_phone = digits(str(data.get("to", "")))
            now = data.get("time") or datetime.utcnow().isoformat()
            sender_name = str(data.get("fromName", me))
            text = str(data.get("text", "")).strip()
            audio_url = str(data.get("audio_url", "")).strip()
            if not text and not audio_url:
                continue

            cur = conn.cursor()
            cur.execute(
                """
                INSERT INTO messages (sender, recipient, sender_name, text, audio_url, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (me, to_phone, sender_name, text, audio_url, now),
            )
            conn.commit()

            payload = json.dumps(
                {
                    "from": me,
                    "fromName": sender_name,
                    "to": to_phone,
                    "text": text,
                    "audio_url": audio_url,
                    "time": now,
                }
            )
            for target in (to_phone, me):
                for sock in list(rooms.get(target, set())):
                    try:
                        await sock.send_text(payload)
                    except Exception:
                        rooms[target].discard(sock)
    except WebSocketDisconnect:
        rooms.get(me, set()).discard(websocket)
