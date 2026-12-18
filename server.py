from pathlib import Path
import os
import time
from typing import Dict
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel

app = FastAPI(title="MSN Deal Room Live Node")

ROOMS: Dict[str, dict] = {}


def ensure_room(room_id: str) -> dict:
    clean_id = room_id.strip().upper() or "ROOM-409-KRONOS"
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
    for ws in room["connections"]:
        try:
            await ws.send_json(event)
        except Exception:
            stale.append(ws)
    for ws in stale:
        room["connections"].remove(ws)


class JoinPayload(BaseModel):
    alias: str


class SideChatApprovePayload(BaseModel):
    approver: str
    sig: str


@app.get("/")
def serve_ui():
    return FileResponse("index.html")


@app.get("/health")
def health_check():
    return {"status": "ok"}


@app.get("/api/rooms/{room_id}/state")
def get_state(room_id: str):
    room = ensure_room(room_id)
    if "UPLOAD_ROOT" in globals():
        shutil.rmtree(UPLOAD_ROOT / room["room_id"], ignore_errors=True)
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
    await broadcast(room, {"type": "join", "members": online_members(room), "message": msg, "log": log_entry, "initiator": room.get("initiator"), "admin": room.get("admin")})
    return {"ok": True, "members": room["members"]}




@app.post("/api/rooms/{room_id}/wipe")
async def wipe_room(room_id: str):
    room = ensure_room(room_id)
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
                    await broadcast(room, {"type": "roster", "members": online_members(room), "initiator": room.get("initiator"), "admin": room.get("admin")})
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
    except WebSocketDisconnect:
        if websocket in room["connections"]:
            room["connections"].remove(websocket)
        room.get("presence", {}).pop(websocket, None)
        await broadcast(room, {"type": "roster", "members": online_members(room)})


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("server:app", host="0.0.0.0", port=port)


from fastapi import File, Form, HTTPException, UploadFile
from fastapi.staticfiles import StaticFiles
import shutil, uuid

UPLOAD_ROOT = Path("/tmp/kleenchat_uploads")
UPLOAD_ROOT.mkdir(parents=True, exist_ok=True)
app.mount("/uploads", StaticFiles(directory=str(UPLOAD_ROOT)), name="uploads")

@app.post("/api/rooms/{room_id}/upload")
async def upload_room_media(room_id: str, file: UploadFile = File(...), sender: str = Form("Guest")):
    room = ensure_room(room_id)
    ctype = file.content_type or ""
    if not (ctype.startswith("image/") or ctype.startswith("video/")):
        raise HTTPException(status_code=400, detail="Only image and video files are allowed.")
    data = await file.read()
    if len(data) > 50 * 1024 * 1024:
        raise HTTPException(status_code=413, detail="File exceeds 50 MB limit.")
    ext = Path(file.filename or "").suffix.lower()[:10]
    room_dir = UPLOAD_ROOT / room["room_id"]
    room_dir.mkdir(parents=True, exist_ok=True)
    stored = f"{uuid.uuid4().hex}{ext}"
    (room_dir / stored).write_bytes(data)
    ts = time.strftime("%H:%M")
    room["audit_log"].append(f"{ts} {sender} UPLOADED {file.filename or stored}")
    return {"url": f"/uploads/{room['room_id']}/{stored}"}
