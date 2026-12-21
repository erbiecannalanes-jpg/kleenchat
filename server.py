import secrets
import hmac
import os
import re
import time
from collections import defaultdict
from fastapi import Header, HTTPException, Request

import shutil
import uuid
from pathlib import Path
from typing import Dict

from fastapi import FastAPI, File, Form, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

DEFAULT_ROOM_ID = "ROOM-409-KRONOS"
UPLOAD_ROOT = Path("/tmp/kleenchat_uploads")
UPLOAD_ROOT.mkdir(parents=True, exist_ok=True)
MAX_UPLOAD_BYTES = 50 * 1024 * 1024

app = FastAPI(title="MSN Deal Room Live Node")
app.mount("/uploads", StaticFiles(directory=str(UPLOAD_ROOT)), name="uploads")

ROOMS: Dict[str, dict] = {}

PUSH_SUBS_FILE = Path("/tmp/kleenchat_push_subs.json")


def _load_persisted_push_subs() -> dict:
    try:
        if PUSH_SUBS_FILE.exists():
            data = json.loads(PUSH_SUBS_FILE.read_text())
            if isinstance(data, dict):
                return data
    except Exception:
        pass
    return {}


def _save_persisted_push_subs(rooms_map: Dict[str, dict]):
    try:
        out = {}
        for rid, r in rooms_map.items():
            subs = r.get("push_subs") or {}
            if subs:
                out[rid] = subs
        PUSH_SUBS_FILE.write_text(json.dumps(out))
    except Exception:
        pass



def ensure_room(room_id: str) -> dict:
    clean_id = (room_id or "").strip().upper() or DEFAULT_ROOM_ID
    if clean_id not in ROOMS:
        now_ts = time.strftime("%H:%M")
        ROOMS[clean_id] = {
            "room_id": clean_id,
            "admin": "INITIATOR",
            "initiator": None,
            "parties": "OPEN DEAL PARTIES",
            "terms": "All talk stays in the room. No jumping off-platform without written release.",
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
            "push_subs": _load_persisted_push_subs().get(clean_id, {}),
        }
    return ROOMS[clean_id]


def online_members(room: dict) -> list:
    presence = room.get("presence", {})
    active = set(room.get("connections", []))
    # Prune presence entries for sockets no longer in connections
    for ws in list(presence.keys()):
        if ws not in active:
            presence.pop(ws, None)
    seen = []
    for ws in room.get("connections", []):
        alias = presence.get(ws)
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
    org_tag: str | None = None
    device_id: str | None = None
    reentry_code: str | None = None


@app.get("/")
def serve_ui():
    return FileResponse("index.html")


@app.head("/")
def head_root():
    return Response(status_code=200)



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
    raw_alias = (payload.alias or "").strip() or "Guest"
    org_tag = re.sub(r"[^A-Za-z0-9_-]", "", (payload.org_tag or "").strip().upper())[:10]
    display_alias = f"{org_tag}-{raw_alias}" if org_tag and not raw_alias.upper().startswith(org_tag + "-") else raw_alias
    device_id = (payload.device_id or "").strip() or f"dev-{uuid.uuid4().hex[:12]}"
    reentry_code = (payload.reentry_code or "").strip().upper()

    devices = room.setdefault("devices", {})
    existing_dev = devices.get(device_id)
    prev_alias = existing_dev.get("alias") if existing_dev else None
    issued_code = existing_dev.get("code") if existing_dev else uuid.uuid4().hex[:6].upper()

    code_matched = any(
        d.get("code") == reentry_code for d in devices.values()
    ) if reentry_code else False

    prefix_collision = False
    if not existing_dev and not code_matched and org_tag:
        prefix_collision = any(
            d.get("org_tag") == org_tag and d.get("device_id") != device_id
            for d in devices.values()
        )

    devices[device_id] = {
        "device_id": device_id,
        "alias": display_alias,
        "org_tag": org_tag,
        "code": issued_code,
        "last_seen": int(time.time()),
    }

    if not room.get("initiator"):
        room["initiator"] = display_alias
        room["admin"] = display_alias
    if display_alias not in room["members"]:
        room["members"].append(display_alias)

    ts = time.strftime("%H:%M")
    if prev_alias and prev_alias != display_alias:
        log_entry = f"{ts} RECONNECTED {prev_alias} -> {display_alias} [{device_id[:6]}]"
        sys_text = f"{display_alias} reconnected (previously {prev_alias})."
    elif code_matched:
        log_entry = f"{ts} VERIFIED RE-ENTRY {display_alias} [{reentry_code}]"
        sys_text = f"{display_alias} re-entered with verified code."
    elif prefix_collision:
        log_entry = f"{ts} [UNVERIFIED RE-ENTRY] {display_alias} shares tag {org_tag}"
        sys_text = f"{display_alias} joined (tag {org_tag} already active — admin check advised)."
    else:
        log_entry = f"{ts} {display_alias} SIGNED IN"
        sys_text = f"{display_alias} signed into the room."

    room["audit_log"].append(log_entry)
    msg = {
        "sender": "SYSTEM",
        "ts": ts,
        "text": sys_text,
        "extraHtml": None,
        "flagged": prefix_collision,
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
    return {
        "ok": True,
        "members": online_members(room),
        "alias": display_alias,
        "device_id": device_id,
        "reentry_code": issued_code,
        "unverified_reentry": prefix_collision,
    }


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
    room["devices"] = {}
    room["presence"].clear()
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
    room["push_subs"] = {}
    _save_persisted_push_subs(ROOMS)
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
                    presence = room.setdefault("presence", {})
                    for old_ws, old_alias in list(presence.items()):
                        if old_alias == alias and old_ws is not websocket:
                            presence.pop(old_ws, None)
                    presence[websocket] = alias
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
    changed = False
    for endpoint, rec in list(subs.items()):
        if not isinstance(rec, dict):
            continue
        sub = rec.get("subscription")
        if not sub or rec.get("alias") == sender:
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
                dead.append(endpoint)
        except Exception:
            pass
    for endpoint in dead:
        subs.pop(endpoint, None)
        changed = True
    if changed:
        _save_persisted_push_subs(ROOMS)


@app.get("/api/push/public-key")
def get_vapid_public_key():
    return {"publicKey": VAPID_PUBLIC_KEY}



ADMIN_ROOM_KEY = os.getenv("KLEENCHAT_ADMIN_KEY", "")
_NEW_ROOM_HITS: dict[str, list[float]] = defaultdict(list)
NEW_ROOM_WINDOW_SEC = 60.0
NEW_ROOM_MAX_PER_WINDOW = 15


def _enforce_new_room_guard(request: Request, x_admin_key: str | None) -> None:
    if not ADMIN_ROOM_KEY:
        raise HTTPException(status_code=503, detail="Room minting disabled")
    if not x_admin_key or not hmac.compare_digest(x_admin_key, ADMIN_ROOM_KEY):
        raise HTTPException(status_code=401, detail="Unauthorized")

    client_ip = request.client.host if request.client else "unknown"
    now = time.monotonic()
    hits = [t for t in _NEW_ROOM_HITS[client_ip] if now - t < NEW_ROOM_WINDOW_SEC]
    if len(hits) >= NEW_ROOM_MAX_PER_WINDOW:
        raise HTTPException(status_code=429, detail="Rate limit exceeded")
    hits.append(now)
    _NEW_ROOM_HITS[client_ip] = hits

@app.post("/api/rooms/{room_id}/push-subscribe")
async def subscribe_push(room_id: str, payload: dict):
    room = ensure_room(room_id)
    alias = str(payload.get("alias", "Guest")).strip() or "Guest"
    device_id = str(payload.get("device_id", "")).strip()
    org_tag = str(payload.get("org_tag", "")).strip().upper()
    sub = payload.get("subscription")
    if not isinstance(sub, dict) or not sub.get("endpoint"):
        raise HTTPException(status_code=400, detail="Missing push subscription endpoint")
    endpoint = sub["endpoint"]
    room.setdefault("push_subs", {})[endpoint] = {
        "alias": alias,
        "device_id": device_id,
        "org_tag": org_tag,
        "subscription": sub,
    }
    _save_persisted_push_subs(ROOMS)
    return {"ok": True}


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("server:app", host="0.0.0.0", port=port)


@app.post("/api/new-room")
async def create_new_room(
    request: Request,
    x_admin_key: str | None = Header(default=None),
):
    _enforce_new_room_guard(request, x_admin_key)
    room_id = f"RM-{secrets.token_hex(3).upper()}"
    room = ensure_room(room_id)
    return {
        "room_id": room["room_id"],
        "url": f"/?room={room['room_id']}",
    }
