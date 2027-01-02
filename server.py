import os
import uuid
from typing import Dict, List

from fastapi import FastAPI, File, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

app = FastAPI()

UPLOAD_DIR = "uploads"
os.makedirs(UPLOAD_DIR, exist_ok=True)
app.mount("/uploads", StaticFiles(directory=UPLOAD_DIR), name="uploads")

MESSAGES: List[dict] = []
CONNECTIONS: Dict[str, List[WebSocket]] = {}


def digits(phone: str) -> str:
    return "".join(ch for ch in (phone or "") if ch.isdigit())


def pair_key(a: str, b: str) -> tuple:
    return tuple(sorted([digits(a), digits(b)]))


async def send_to_phone(phone: str, payload: dict) -> bool:
    key = digits(phone)
    sockets = CONNECTIONS.get(key, [])
    delivered = False
    alive: List[WebSocket] = []
    for ws in sockets:
        try:
            await ws.send_json(payload)
            delivered = True
            alive.append(ws)
        except Exception:
            pass
    if alive:
        CONNECTIONS[key] = alive
    else:
        CONNECTIONS.pop(key, None)
    return delivered


@app.get("/")
def home():
    return FileResponse("index.html")


@app.get("/history/{me}/{peer}")
def history(me: str, peer: str):
    key = pair_key(me, peer)
    return [m for m in MESSAGES if pair_key(m["from"], m["to"]) == key]


@app.post("/upload")
async def upload_media(file: UploadFile = File(...)):
    ext = os.path.splitext(file.filename or "")[1].lower() or ".bin"
    name = f"{uuid.uuid4().hex}{ext}"
    path = os.path.join(UPLOAD_DIR, name)
    content = await file.read()
    with open(path, "wb") as f:
        f.write(content)
    ctype = file.content_type or ""
    media_type = "video" if ctype.startswith("video/") else ("audio" if ctype.startswith("audio/") else "image")
    return {"url": f"/uploads/{name}", "media_type": media_type}


@app.delete("/messages/{msg_id}")
async def delete_message(msg_id: str, phone: str = ""):
    global MESSAGES
    target = next((m for m in MESSAGES if m["id"] == msg_id), None)
    if not target:
        raise HTTPException(status_code=404, detail="Not found")
    MESSAGES = [m for m in MESSAGES if m["id"] != msg_id]
    payload = {"type": "delete", "id": msg_id}
    await send_to_phone(target["from"], payload)
    await send_to_phone(target["to"], payload)
    return {"ok": True}


@app.websocket("/ws/{phone}")
async def ws_endpoint(websocket: WebSocket, phone: str):
    key = digits(phone)
    await websocket.accept()
    CONNECTIONS.setdefault(key, []).append(websocket)

    try:
        while True:
            data = await websocket.receive_json()
            msg_type = data.get("type", "message")

            if msg_type == "read":
                ids = set(str(i) for i in data.get("ids", []))
                peer = digits(data.get("peer", ""))
                for m in MESSAGES:
                    if m["id"] in ids and digits(m["from"]) == peer and digits(m["to"]) == key:
                        m["status"] = "read"
                        await send_to_phone(peer, {"type": "status", "id": m["id"], "status": "read"})
                continue

            to_phone = digits(data.get("to", ""))
            msg = {
                "id": uuid.uuid4().hex[:10],
                "from": key,
                "fromName": (data.get("fromName") or key).strip(),
                "to": to_phone,
                "text": (data.get("text") or "").strip(),
                "media_url": data.get("media_url") or "",
                "media_type": data.get("media_type") or "",
                "audio_url": data.get("audio_url") or "",
                "status": "sent",
            }
            MESSAGES.append(msg)

            delivered = await send_to_phone(to_phone, msg)
            if delivered:
                msg["status"] = "delivered"

            await send_to_phone(key, msg)
    except WebSocketDisconnect:
        pass
    finally:
        sockets = CONNECTIONS.get(key, [])
        if websocket in sockets:
            sockets.remove(websocket)
        if not sockets:
            CONNECTIONS.pop(key, None)
