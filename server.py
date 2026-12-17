import os
import time
from typing import Dict
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel

app = FastAPI(title="MSN Deal Room Live Node")

ROOMS: Dict[str, dict] = {}


def ensure_room(room_id: str) -> dict:
    clean_id = room_id.strip().upper() or "ROOM-884-ALPHA"
    if clean_id not in ROOMS:
        ROOMS[clean_id] = {
            "room_id": clean_id,
            "admin": "[ADMIN_01]",
            "parties": "[PARTY_A] <--> [PARTY_B]",
            "terms": "No side deals or direct outreach without written release.",
            "members": ["[ADMIN_01]", "[PARTY_A]", "[PARTY_B]"],
            "messages": [
                {
                    "sender": "[ADMIN_01]",
                    "ts": "14:02",
                    "text": "Intro active. Keep all deal terms, files, and media in this room.",
                    "extraHtml": None,
                    "flagged": False,
                },
                {
                    "sender": "[PARTY_A]",
                    "ts": "14:04",
                    "text": "Ready to review scope, pricing, and batch photos.",
                    "extraHtml": None,
                    "flagged": False,
                },
                {
                    "sender": "[PARTY_B]",
                    "ts": "14:05",
                    "text": "What's your IG or Signal handle?",
                    "extraHtml": None,
                    "flagged": True,
                },
            ],
            "audit_log": [
                f"14:01 {clean_id} CREATED",
                "14:05 FLAG: HANDLE / CONTACT FISHING",
            ],
            "sidechat": {
                "requested_by": "[PARTY_B]",
                "target": "[PARTY_A] <--> [PARTY_B]",
                "reason": "Share compliance files",
                "approvals": {
                    "[PARTY_B]": "9f8a..2c1b",
                    "[PARTY_A]": None,
                    "[ADMIN_01]": None,
                },
                "unlocked": False,
            },
            "connections": [],
        }
    return ROOMS[clean_id]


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
    return {
        "room_id": room["room_id"],
        "admin": room["admin"],
        "parties": room["parties"],
        "terms": room["terms"],
        "members": room["members"],
        "messages": room["messages"],
        "audit_log": room["audit_log"],
        "sidechat": room["sidechat"],
    }


@app.post("/api/rooms/{room_id}/join")
async def join_room(room_id: str, payload: JoinPayload):
    room = ensure_room(room_id)
    alias = payload.alias.strip() or "Guest"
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
    await broadcast(room, {"type": "join", "members": room["members"], "message": msg, "log": log_entry})
    return {"ok": True, "members": room["members"]}


@app.post("/api/rooms/{room_id}/sidechat/approve")
async def approve_sidechat(room_id: str, payload: SideChatApprovePayload):
    room = ensure_room(room_id)
    sc = room["sidechat"]
    sc["approvals"][payload.approver] = payload.sig
    ts = time.strftime("%H:%M")
    log_entry = f"{ts} SIDE-CHAT APPROVED BY {payload.approver}"
    room["audit_log"].append(log_entry)

    if all(sc["approvals"].get(k) for k in ["[PARTY_B]", "[PARTY_A]", "[ADMIN_01]"]):
        sc["unlocked"] = True
        unlock_log = f"{ts} SIDE-CHAT UNLOCKED (3/3)"
        room["audit_log"].append(unlock_log)

    await broadcast(room, {"type": "sidechat", "sidechat": sc, "audit_log": room["audit_log"]})
    return sc


@app.post("/api/rooms/{room_id}/wipe")
async def wipe_room(room_id: str):
    room = ensure_room(room_id)
    ts = time.strftime("%H:%M")
    room["messages"] = [
        {
            "sender": "SYSTEM",
            "ts": ts,
            "text": "[WIPED] Room keys destroyed, media purged, and thread cleared.",
            "extraHtml": None,
            "flagged": False,
        }
    ]
    room["audit_log"].append(f"{ts} ROOM WIPED BY ADMIN")
    await broadcast(
        room,
        {
            "type": "wipe",
            "messages": room["messages"],
            "audit_log": room["audit_log"],
        },
    )
    return {"ok": True}


@app.websocket("/ws/{room_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str):
    room = ensure_room(room_id)
    await websocket.accept()
    room["connections"].append(websocket)
    try:
        while True:
            data = await websocket.receive_json()
            kind = data.get("type")
            ts = time.strftime("%H:%M")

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


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("server:app", host="0.0.0.0", port=port)
