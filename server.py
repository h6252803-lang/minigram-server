import json
import sqlite3
from datetime import datetime
from typing import Dict, Set
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

conn = sqlite3.connect("messages.db", check_same_thread=False)
conn.execute("""
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sender TEXT,
    recipient TEXT,
    sender_name TEXT,
    text TEXT,
    created_at TEXT
)
""")
conn.commit()

rooms: Dict[str, Set[WebSocket]] = {}

def digits(phone: str) -> str:
    return "".join(ch for ch in phone if ch.isdigit())

@app.get("/")
def health():
    return {"status": "ok"}

@app.get("/history/{my_phone}/{peer_phone}")
def get_history(my_phone: str, peer_phone: str):
    me, peer = digits(my_phone), digits(peer_phone)
    rows = conn.execute("""
        SELECT sender, recipient, sender_name, text, created_at
        FROM messages
        WHERE (sender = ? AND recipient = ?) OR (sender = ? AND recipient = ?)
        ORDER BY id ASC LIMIT 100
    """, (me, peer, peer, me)).fetchall()
    return [
        {"from": r[0], "to": r[1], "fromName": r[2], "text": r[3], "time": r[4]}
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
            now = data.get("time") or datetime.now().strftime("%H:%M")
            sender_name = data.get("fromName", "+" + me)
            text = data.get("text", "")

            conn.execute(
                "INSERT INTO messages (sender, recipient, sender_name, text, created_at) VALUES (?, ?, ?, ?, ?)",
                (me, to_phone, sender_name, text, now),
            )
            conn.commit()

            payload = json.dumps({
                "from": me,
                "fromName": sender_name,
                "to": to_phone,
                "text": text,
                "time": now,
            })
            for target in (to_phone, me):
                for sock in list(rooms.get(target, set())):
                    try:
                        await sock.send_text(payload)
                    except Exception:
                        rooms[target].discard(sock)
    except WebSocketDisconnect:
        rooms.get(me, set()).discard(websocket)
        
from fastapi import Body

@app.post("/login")
def login(payload: dict = Body(...)):
    phone = str(payload.get("phone", "")).strip()
    if not phone:
        return {"ok": False, "error": "phone required"}
    return {"ok": True, "phone": phone, "user": phone}

@app.get("/messages")
def get_messages(phone: str = ""):
    cur = conn.cursor()
    if phone:
        rows = cur.execute(
            "SELECT id, sender, recipient, sender_name, text, created_at FROM messages WHERE sender = ? OR recipient = ? ORDER BY id ASC",
            (phone, phone),
        ).fetchall()
    else:
        rows = cur.execute(
            "SELECT id, sender, recipient, sender_name, text, created_at FROM messages ORDER BY id ASC"
        ).fetchall()
    return [
        {
            "id": r[0],
            "sender": r[1],
            "recipient": r[2],
            "sender_name": r[3],
            "text": r[4],
            "created_at": r[5],
        }
        for r in rows
    ]

@app.post("/messages")
def send_message(payload: dict = Body(...)):
    sender = str(payload.get("sender", "")).strip()
    recipient = str(payload.get("recipient", "")).strip()
    sender_name = str(payload.get("sender_name", sender)).strip()
    text = str(payload.get("text", "")).strip()
    created_at = datetime.utcnow().isoformat()
    conn.execute(
        "INSERT INTO messages (sender, recipient, sender_name, text, created_at) VALUES (?, ?, ?, ?, ?)",
        (sender, recipient, sender_name, text, created_at),
    )
    conn.commit()
    return {"ok": True, "created_at": created_at}
