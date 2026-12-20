import os
import shutil
import time
import uuid
from pathlib import Path
from typing import Dict

from fastapi import FastAPI, File, Form, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

DEFAULT_ROOM_ID = "ROOM-409-KRONOS"
UPLOAD_ROOT = Path("/tmp/kleenchat_uploads")
UPLOAD_ROOT.mkdir(parents=True, exist_ok=True)
MAX_UPLOAD_BYTES = 50 * 1024 * 1024

app = FastAPI(title="MSN Deal Room Live Node")
app.mount("/uploads", StaticFiles(directory=str(UPLOAD_ROOT)), name="uploads")

ROOMS: Dict[str, dict] = {}


def ensure_room(room_id: str) -> dict:
    clean_id = (room_id or "").strip().upper() or DEFAULT_ROOM_ID
    if clean_id not in ROOMS:
        now_ts = time.strftime("%H:%M")
        ROOMS[clean_id] = {
            "room_id": clean_id,
            "admin": "ROOM HOST",
            "initiator": None,
            "parties": "OPEN DEAL PARTIES",
            "terms": "No side deals or direct outreach without written release.",
            "members": [],
            "messages": [
                {
                    "sender": "SYSTEM",
                    "ts": now_ts,
                    "text": "Room ready. Share this link to bring participants in under their chosen aliases.",
                    "extraHtml": None,
                    "flagged": False,
                },
            ],
            "audit_log": [f"{now_ts} {clean_id} INITIALIZED"],
            "connections": [],
            "presence": {},
        }
    return ROOMS[clean_id]


def online_members(room: dict) -> list:
    seen = []
    for ws in room["connections"]:
        alias = room.get("presence", {}).get(ws)
        if alias and alias not in seen:
            seen.append(alias)
    return seen


async def broadcast(room: dict, event: dict):
    stale = []
    for ws in list(room["connections"]):
        try:
            await ws.send_json(event)
        except Exception:
            stale.append(ws)
    for ws in stale:
        if ws in room["connections"]:
            room["connections"].remove(ws)
        room.get("presence", {}).pop(ws, None)


class JoinPayload(BaseModel):
    alias: str


@app.get("/")
def serve_ui():
    return FileResponse("index.html")



@app.get("/manifest.json")
def serve_manifest():
    return FileResponse("manifest.json", media_type="application/manifest+json")


@app.get("/sw.js")
def serve_sw():
    return FileResponse("sw.js", media_type="application/javascript")


@app.get("/health")
def health_check():
    return {"status": "ok"}


@app.get("/api/rooms/{room_id}/state")
def get_state(room_id: str):
    room = ensure_room(room_id)
    return {
        "room_id": room["room_id"],
        "admin": room["admin"],
        "initiator": room.get("initiator"),
        "parties": room["parties"],
        "terms": room["terms"],
        "members": online_members(room),
        "messages": room["messages"],
        "audit_log": room["audit_log"],
    }


@app.post("/api/rooms/{room_id}/join")
async def join_room(room_id: str, payload: JoinPayload):
    room = ensure_room(room_id)
    alias = payload.alias.strip() or "Guest"
    if not room.get("initiator"):
        room["initiator"] = alias
        room["admin"] = alias
    if alias not in room["members"]:
        room["members"].append(alias)
    ts = time.strftime("%H:%M")
    log_entry = f"{ts} {alias} SIGNED IN"
    room["audit_log"].append(log_entry)
    msg = {
        "sender": "SYSTEM",
        "ts": ts,
        "text": f"{alias} signed into the room.",
        "extraHtml": None,
        "flagged": False,
    }
    room["messages"].append(msg)
    await broadcast(
        room,
        {
            "type": "join",
            "members": online_members(room),
            "message": msg,
            "log": log_entry,
            "initiator": room.get("initiator"),
            "admin": room.get("admin"),
        },
    )
    return {"ok": True, "members": room["members"]}


@app.post("/api/rooms/{room_id}/upload")
async def upload_room_media(
    room_id: str,
    file: UploadFile = File(...),
    sender: str = Form("Guest"),
):
    room = ensure_room(room_id)
    ctype = file.content_type or ""
    if not (ctype.startswith("image/") or ctype.startswith("video/")):
        raise HTTPException(status_code=400, detail="Only image and video files are allowed.")

    data = await file.read()
    if len(data) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail="File exceeds 50 MB limit.")

    ext = Path(file.filename or "").suffix.lower()[:10]
    room_dir = UPLOAD_ROOT / room["room_id"]
    room_dir.mkdir(parents=True, exist_ok=True)
    stored = f"{uuid.uuid4().hex}{ext}"
    (room_dir / stored).write_bytes(data)

    ts = time.strftime("%H:%M")
    safe_sender = (sender or "Guest").strip() or "Guest"
    room["audit_log"].append(f"{ts} {safe_sender} UPLOADED {file.filename or stored}")
    return {"url": f"/uploads/{room['room_id']}/{stored}"}


@app.post("/api/rooms/{room_id}/wipe")
async def wipe_room(room_id: str):
    room = ensure_room(room_id)
    shutil.rmtree(UPLOAD_ROOT / room["room_id"], ignore_errors=True)

    ts = time.strftime("%H:%M")
    room["members"] = []
    room["initiator"] = None
    room["admin"] = "ROOM HOST"
    room["messages"] = [
        {
            "sender": "SYSTEM",
            "ts": ts,
            "text": "[WIPED] Room keys destroyed, media purged, roster cleared, and thread wiped.",
            "extraHtml": None,
            "flagged": False,
        }
    ]
    room["audit_log"].append(f"{ts} ROOM WIPED")
    await broadcast(
        room,
        {
            "type": "wipe",
            "members": online_members(room),
            "messages": room["messages"],
            "audit_log": room["audit_log"],
        },
    )
    return {"ok": True}


@app.websocket("/ws/{room_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str):
    room = ensure_room(room_id)
    room.setdefault("presence", {})
    await websocket.accept()
    room["connections"].append(websocket)
    try:
        while True:
            data = await websocket.receive_json()
            kind = data.get("type")
            ts = time.strftime("%H:%M")

            if kind == "ping":
                try:
                    await websocket.send_json({"type": "pong"})
                except Exception:
                    pass
                continue

            if kind == "identify":
                alias = str(data.get("alias", "")).strip()
                if alias:
                    if not room.get("initiator"):
                        room["initiator"] = alias
                        room["admin"] = alias
                    room.setdefault("presence", {})[websocket] = alias
                    if alias not in room["members"]:
                        room["members"].append(alias)
                    await broadcast(
                        room,
                        {
                            "type": "roster",
                            "members": online_members(room),
                            "initiator": room.get("initiator"),
                            "admin": room.get("admin"),
                        },
                    )
                continue

            if kind == "message":
                msg = {
                    "sender": data.get("sender", "Guest"),
                    "ts": ts,
                    "text": data.get("text", ""),
                    "extraHtml": data.get("extraHtml"),
                    "flagged": bool(data.get("flagged")),
                }
                room["messages"].append(msg)
                new_logs = []
                if msg["flagged"]:
                    entry = f"{ts} FLAG ON {msg['sender']}"
                    room["audit_log"].append(entry)
                    new_logs.append(entry)
                if data.get("logEntry"):
                    room["audit_log"].append(data["logEntry"])
                    new_logs.append(data["logEntry"])
                await broadcast(room, {"type": "message", "message": msg, "logs": new_logs})
                send_push_to_room(room, msg["sender"], f"Kleenchat · {room['room_id']}", f"{msg['sender']}: {msg['text'] or 'New attachment'}", f"msg-{room['room_id']}")

            elif kind == "nudge":
                sender = data.get("sender", "Guest")
                msg = {
                    "sender": "SYSTEM",
                    "ts": ts,
                    "text": f"{sender} just sent a Nudge.",
                    "extraHtml": None,
                    "flagged": False,
                }
                room["messages"].append(msg)
                await broadcast(room, {"type": "nudge", "sender": sender, "message": msg})
                send_push_to_room(room, sender, f"Kleenchat · {room['room_id']}", f"{sender} nudged the room.", f"nudge-{room['room_id']}")
    except WebSocketDisconnect:
        if websocket in room["connections"]:
            room["connections"].remove(websocket)
        room.get("presence", {}).pop(websocket, None)
        await broadcast(room, {"type": "roster", "members": online_members(room)})



import json
from pywebpush import webpush, WebPushException

VAPID_PUBLIC_KEY = os.environ.get("VAPID_PUBLIC_KEY", "").strip()
VAPID_PRIVATE_KEY = os.environ.get("VAPID_PRIVATE_KEY", "").strip()
VAPID_SUBJECT = os.environ.get("VAPID_SUBJECT", "mailto:admin@kleenchat.local").strip()


def send_push_to_room(room: dict, sender: str, title: str, body: str, tag: str):
    if not (VAPID_PUBLIC_KEY and VAPID_PRIVATE_KEY):
        return
    subs = room.get("push_subs", {})
    payload = json.dumps({"title": title, "body": body, "tag": tag})
    dead = []
    for alias, sub in list(subs.items()):
        if alias == sender:
            continue
        try:
            webpush(
                subscription_info=sub,
                data=payload,
                vapid_private_key=VAPID_PRIVATE_KEY,
                vapid_claims={"sub": VAPID_SUBJECT},
            )
        except WebPushException as exc:
            if exc.response is not None and exc.response.status_code in (404, 410):
                dead.append(alias)
        except Exception:
            pass
    for alias in dead:
        subs.pop(alias, None)


@app.get("/api/push/public-key")
def get_vapid_public_key():
    return {"publicKey": VAPID_PUBLIC_KEY}


@app.post("/api/rooms/{room_id}/push-subscribe")
async def subscribe_push(room_id: str, payload: dict):
    room = ensure_room(room_id)
    alias = str(payload.get("alias", "Guest")).strip() or "Guest"
    sub = payload.get("subscription")
    if not sub:
        raise HTTPException(status_code=400, detail="Missing push subscription")
    room.setdefault("push_subs", {})[alias] = sub
    return {"ok": True}


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("server:app", host="0.0.0.0", port=port)
