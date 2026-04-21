"""
VoidDrop Signaling Server
Zero-trace WebRTC signaling — only relays offer/answer/ICE candidates.
No file data. No identity logging.
"""

import asyncio
import json
import time
from collections import defaultdict
from typing import Dict, List

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded
import uvicorn

# ─── Rate Limiter ────────────────────────────────────────────────
limiter = Limiter(key_func=get_remote_address)
app = FastAPI(title="VoidDrop Signaling", docs_url=None, redoc_url=None)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# ─── CORS ────────────────────────────────────────────────────────
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Replace with your frontend URL in prod
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── Session Registry ────────────────────────────────────────────
# session_id -> { "peers": [ws1, ws2], "created_at": timestamp, "last_active": timestamp }
sessions: Dict[str, dict] = {}
SESSION_TIMEOUT = 600  # 10 minutes

VALID_CHARS = set("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")

def validate_session_id(session_id: str) -> bool:
    return len(session_id) == 5 and all(c in VALID_CHARS for c in session_id.upper())

async def cleanup_expired_sessions():
    """Background task — removes sessions older than SESSION_TIMEOUT."""
    while True:
        await asyncio.sleep(60)  # check every minute
        now = time.time()
        expired = [
            sid for sid, data in sessions.items()
            if now - data["last_active"] > SESSION_TIMEOUT
        ]
        for sid in expired:
            for ws in sessions[sid]["peers"]:
                try:
                    await ws.close(code=4000, reason="Session expired")
                except Exception:
                    pass
            del sessions[sid]
        if expired:
            print(f"[cleanup] Removed {len(expired)} expired sessions")

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(cleanup_expired_sessions())

# ─── WebSocket Endpoint ───────────────────────────────────────────
@app.websocket("/ws/{session_id}")
async def websocket_endpoint(websocket: WebSocket, session_id: str):
    session_id = session_id.upper()

    # Validate session ID format
    if not validate_session_id(session_id):
        await websocket.close(code=4001, reason="Invalid session ID")
        return

    await websocket.accept()

    # Initialize session if new
    if session_id not in sessions:
        sessions[session_id] = {
            "peers": [],
            "created_at": time.time(),
            "last_active": time.time(),
        }

    session = sessions[session_id]

    # Reject if session is full (max 2 peers)
    if len(session["peers"]) >= 2:
        await websocket.send_text(json.dumps({
            "type": "error",
            "message": "Session is full. Only 2 peers allowed."
        }))
        await websocket.close(code=4002, reason="Session full")
        return

    # Assign role
    session["peers"].append(websocket)
    peer_index = len(session["peers"]) - 1
    role = "sender" if peer_index == 0 else "receiver"

    print(f"[{session_id}] {role} connected. Peers: {len(session['peers'])}/2")

    # Notify this peer of their role
    await websocket.send_text(json.dumps({
        "type": "role",
        "role": role,
        "session_id": session_id,
        "peer_count": len(session["peers"])
    }))

    # Notify other peer that partner has joined
    if len(session["peers"]) == 2:
        other_ws = session["peers"][1 - peer_index]
        try:
            await other_ws.send_text(json.dumps({
                "type": "peer_joined",
                "peer_count": 2
            }))
            await websocket.send_text(json.dumps({
                "type": "peer_joined",
                "peer_count": 2
            }))
        except Exception:
            pass

    try:
        async for raw_message in websocket.iter_text():
            session["last_active"] = time.time()

            try:
                message = json.loads(raw_message)
            except json.JSONDecodeError:
                continue

            msg_type = message.get("type", "")

            # Only relay signaling messages — never file data
            ALLOWED_TYPES = {"offer", "answer", "candidate", "burn", "transfer_complete", "metadata"}
            if msg_type not in ALLOWED_TYPES:
                continue

            # Relay to the other peer
            other_peers = [p for p in session["peers"] if p != websocket]
            for other_ws in other_peers:
                try:
                    await other_ws.send_text(raw_message)
                except Exception:
                    pass

            # Handle burn-after-send
            if msg_type == "burn":
                print(f"[{session_id}] Burn signal received. Closing session.")
                for peer in session["peers"]:
                    try:
                        await peer.send_text(json.dumps({"type": "session_burned"}))
                        await peer.close(code=1000, reason="Transfer complete")
                    except Exception:
                        pass
                if session_id in sessions:
                    del sessions[session_id]
                return

    except WebSocketDisconnect:
        pass
    except Exception as e:
        print(f"[{session_id}] Error: {e}")
    finally:
        # Remove this peer from session
        if session_id in sessions:
            sessions[session_id]["peers"] = [
                p for p in sessions[session_id]["peers"] if p != websocket
            ]
            # Notify remaining peer
            for remaining in sessions[session_id]["peers"]:
                try:
                    await remaining.send_text(json.dumps({
                        "type": "peer_disconnected"
                    }))
                except Exception:
                    pass
            # Delete empty sessions
            if not sessions[session_id]["peers"]:
                del sessions[session_id]
                print(f"[{session_id}] Session deleted (all peers disconnected)")
            else:
                print(f"[{session_id}] One peer disconnected. Remaining: {len(sessions[session_id]['peers'])}")

# ─── Health Check ─────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "ok", "active_sessions": len(sessions)}

# ─── Run ──────────────────────────────────────────────────────────
if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
