import json
import os
import sqlite3
import uuid
from pathlib import Path
from typing import Dict, List

from fastapi import FastAPI, File, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent
INDEX_PATH = BASE_DIR / "index.html"
DB_PATH = Path(os.getenv("DB_PATH", str(BASE_DIR / "minigram.db")))
MEDIA_DIR = Path(os.getenv("MEDIA_DIR", str(BASE_DIR / "uploads")))
MEDIA_DIR.mkdir(parents=True, exist_ok=True)

MAX_IMAGE_BYTES = 10 * 1024 * 1024
MAX_VIDEO_BYTES = 30 * 1024 * 1024
MAX_AUDIO_BYTES = 15 * 1024 * 1024

ALLOWED_IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".gif"}
ALLOWED_VIDEO_EXTS = {".mp4", ".mov", ".webm", ".mkv", ".3gp"}
ALLOWED_AUDIO_EXTS = {".webm", ".m4a", ".mp3", ".ogg", ".wav", ".aac"}

app = FastAPI(title="MiniGram Server")
app.mount("/uploads", StaticFiles(directory=str(MEDIA_DIR)), name="uploads")


def digits(value: str) -> str:
    return "".join(ch for ch in (value or "") if ch.isdigit())


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    conn = get_db()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sender TEXT NOT NULL,
            receiver TEXT NOT NULL,
            from_name TEXT DEFAULT '',
            text TEXT DEFAULT '',
            audio_url TEXT DEFAULT '',
            media_url TEXT DEFAULT '',
            media_type TEXT DEFAULT '',
            status TEXT DEFAULT 'sent',
            created_at TEXT DEFAULT ''
        )
        """
    )
    conn.commit()
    conn.close()


init_db()

active_connections: Dict[str, List[WebSocket]] = {}


async def send_to_phone(phone: str, payload: dict) -> None:
    phone_d = digits(phone)
    sockets = list(active_connections.get(phone_d, []))
    if not sockets:
        return
    raw = json.dumps(payload, ensure_ascii=False)
    dead: List[WebSocket] = []
    for ws in sockets:
        try:
            await ws.send_text(raw)
        except Exception:
            dead.append(ws)
    if dead:
        active_connections[phone_d] = [s for s in active_connections.get(phone_d, []) if s not in dead]


def row_to_msg(row: sqlite3.Row) -> dict:
    return {
        "id": row["id"],
        "from": row["sender"],
        "to": row["receiver"],
        "fromName": row["from_name"] or row["sender"],
        "text": row["text"] or "",
        "audio_url": row["audio_url"] or "",
        "media_url": row["media_url"] or "",
        "media_type": row["media_type"] or "",
        "status": row["status"] or "sent",
        "time": row["created_at"] or "",
    }


@app.get("/")
async def index():
    if not INDEX_PATH.exists():
        raise HTTPException(status_code=404, detail="index.html topilmadi")
    return FileResponse(str(INDEX_PATH))


@app.get("/history/{me}/{peer}")
async def history(me: str, peer: str):
    me_d = digits(me)
    peer_d = digits(peer)
    conn = get_db()
    cur = conn.cursor()
    rows = cur.execute(
        """
        SELECT * FROM messages
        WHERE (sender = ? AND receiver = ?) OR (sender = ? AND receiver = ?)
        ORDER BY id ASC
        """,
        (me_d, peer_d, peer_d, me_d),
    ).fetchall()
    conn.close()
    return [row_to_msg(r) for r in rows]


@app.post("/upload-media")
async def upload_media(file: UploadFile = File(...)):
    orig_name = file.filename or "media"
    ext = Path(orig_name).suffix.lower()
    content_type = (file.content_type or "").lower()

    if content_type.startswith("video/") or ext in ALLOWED_VIDEO_EXTS:
        media_type = "video"
        max_bytes = MAX_VIDEO_BYTES
        safe_ext = ext if ext in ALLOWED_VIDEO_EXTS else ".mp4"
    elif content_type.startswith("image/") or ext in ALLOWED_IMAGE_EXTS:
        media_type = "image"
        max_bytes = MAX_IMAGE_BYTES
        safe_ext = ext if ext in ALLOWED_IMAGE_EXTS else ".jpg"
    else:
        raise HTTPException(status_code=400, detail="Faqat rasm yoki video yuklash mumkin")

    data = await file.read()
    if not data:
        raise HTTPException(status_code=400, detail="Fayl bo‘sh")
    if len(data) > max_bytes:
        limit_mb = max_bytes // (1024 * 1024)
        raise HTTPException(status_code=413, detail=f"Fayl hajmi {limit_mb} MB dan oshmasin")

    filename = f"{uuid.uuid4().hex}{safe_ext}"
    out_path = MEDIA_DIR / filename
    out_path.write_bytes(data)
    return {"ok": True, "url": f"/uploads/{filename}", "media_type": media_type}


@app.post("/upload-audio")
async def upload_audio(file: UploadFile = File(...)):
    orig_name = file.filename or "voice.webm"
    ext = Path(orig_name).suffix.lower()
    safe_ext = ext if ext in ALLOWED_AUDIO_EXTS else ".webm"

    data = await file.read()
    if not data:
        raise HTTPException(status_code=400, detail="Audio fayl bo‘sh")
    if len(data) > MAX_AUDIO_BYTES:
        raise HTTPException(status_code=413, detail="Audio hajmi 15 MB dan oshmasin")

    filename = f"voice_{uuid.uuid4().hex}{safe_ext}"
    out_path = MEDIA_DIR / filename
    out_path.write_bytes(data)
    return {"ok": True, "url": f"/uploads/{filename}"}


@app.delete("/messages/{msg_id}")
async def delete_message(msg_id: int, phone: str = ""):
    phone_d = digits(phone)
    conn = get_db()
    cur = conn.cursor()
    row = cur.execute("SELECT * FROM messages WHERE id = ?", (msg_id,)).fetchone()
    if not row:
        conn.close()
        raise HTTPException(status_code=404, detail="Xabar topilmadi")

    sender = row["sender"]
    receiver = row["receiver"]
    if phone_d and phone_d not in (sender, receiver):
        conn.close()
        raise HTTPException(status_code=403, detail="Bu xabarni o‘chirishga ruxsat yo‘q")

    for url_col in ("media_url", "audio_url"):
        url_val = row[url_col] or ""
        if url_val.startswith("/uploads/"):
            file_path = MEDIA_DIR / Path(url_val).name
            if file_path.exists():
                try:
                    file_path.unlink()
                except OSError:
                    pass

    cur.execute("DELETE FROM messages WHERE id = ?", (msg_id,))
    conn.commit()
    conn.close()

    delete_payload = {"type": "delete", "id": msg_id, "from": sender, "to": receiver}
    await send_to_phone(sender, delete_payload)
    await send_to_phone(receiver, delete_payload)

    return {"ok": True, "id": msg_id}


@app.websocket("/ws/{phone}")
async def websocket_endpoint(websocket: WebSocket, phone: str):
    me = digits(phone)
    await websocket.accept()
    active_connections.setdefault(me, []).append(websocket)

    # Offline paytda kelgan xabarlarni delivered qilish
    conn = get_db()
    cur = conn.cursor()
    pending_rows = cur.execute(
        "SELECT id, sender FROM messages WHERE receiver = ? AND status = 'sent'",
        (me,),
    ).fetchall()
    if pending_rows:
        ids = [r["id"] for r in pending_rows]
        placeholders = ",".join("?" for _ in ids)
        cur.execute(f"UPDATE messages SET status = 'delivered' WHERE id IN ({placeholders})", ids)
        conn.commit()
        by_sender: Dict[str, List[int]] = {}
        for r in pending_rows:
            by_sender.setdefault(r["sender"], []).append(r["id"])
        for snd, snd_ids in by_sender.items():
            await send_to_phone(snd, {"type": "status", "ids": snd_ids, "status": "delivered"})
    conn.close()

    try:
        while True:
            raw = await websocket.receive_text()
            data = json.loads(raw)
            msg_type = data.get("type", "message")

            if msg_type == "read":
                peer = digits(data.get("peer", ""))
                ids = data.get("ids") or []
                conn = get_db()
                cur = conn.cursor()
                if ids:
                    clean_ids = [int(i) for i in ids if str(i).isdigit()]
                    if clean_ids:
                        placeholders = ",".join("?" for _ in clean_ids)
                        cur.execute(
                            f"""
                            UPDATE messages
                            SET status = 'read'
                            WHERE sender = ? AND receiver = ? AND id IN ({placeholders})
                            """,
                            [peer, me, *clean_ids],
                        )
                        conn.commit()
                        await send_to_phone(peer, {"type": "status", "ids": clean_ids, "status": "read"})
                else:
                    rows = cur.execute(
                        "SELECT id FROM messages WHERE sender = ? AND receiver = ? AND status != 'read'",
                        (peer, me),
                    ).fetchall()
                    updated_ids = [r["id"] for r in rows]
                    if updated_ids:
                        cur.execute(
                            "UPDATE messages SET status = 'read' WHERE sender = ? AND receiver = ? AND status != 'read'",
                            (peer, me),
                        )
                        conn.commit()
                        await send_to_phone(peer, {"type": "status", "ids": updated_ids, "status": "read"})
                conn.close()
                continue

            to_phone = digits(data.get("to", ""))
            if not to_phone:
                continue

            from_name = (data.get("fromName") or me).strip()
            text = (data.get("text") or "").strip()
            audio_url = (data.get("audio_url") or "").strip()
            media_url = (data.get("media_url") or "").strip()
            media_type = (data.get("media_type") or "").strip()
            created_at = data.get("time") or ""

            if not (text or audio_url or media_url):
                continue

            receiver_online = bool(active_connections.get(to_phone))
            initial_status = "delivered" if receiver_online else "sent"

            conn = get_db()
            cur = conn.cursor()
            cur.execute(
                """
                INSERT INTO messages (
                    sender, receiver, from_name, text, audio_url, media_url, media_type, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (me, to_phone, from_name, text, audio_url, media_url, media_type, initial_status, created_at),
            )
            msg_id = cur.lastrowid
            conn.commit()
            conn.close()

            payload = {
                "id": msg_id,
                "from": me,
                "to": to_phone,
                "fromName": from_name,
                "text": text,
                "audio_url": audio_url,
                "media_url": media_url,
                "media_type": media_type,
                "status": initial_status,
                "time": created_at,
            }

            await send_to_phone(me, payload)
            if to_phone != me:
                await send_to_phone(to_phone, payload)

    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        conns = active_connections.get(me, [])
        if websocket in conns:
            conns.remove(websocket)
        if not conns and me in active_connections:
            del active_connections[me]
