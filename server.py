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
