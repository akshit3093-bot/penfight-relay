import asyncio
import json
import os
import random
import websockets

ROOMS = {}
CONN_META = {}


def _gen_room_code():
    for _ in range(50):
        code = f"{random.randint(0, 9999):04d}"
        if code not in ROOMS:
            return code
    return str(random.randint(1000, 9999))


async def _send_json(ws, payload):
    try:
        await ws.send(json.dumps(payload))
    except Exception:
        pass


async def _broadcast(room_code, payload, exclude=None):
    room = ROOMS.get(room_code)
    if not room:
        return
    for peer in list(room["clients"]):
        if peer is not exclude:
            await _send_json(peer, payload)


async def _handle_client(ws):
    CONN_META[ws] = {"room": None, "slot": None}
    await _send_json(ws, {"type": "connected"})
    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except Exception:
                await _send_json(ws, {"type": "error", "message": "Invalid JSON"})
                continue

            if not isinstance(msg, dict):
                continue

            mtype = msg.get("type")
            meta = CONN_META.get(ws, {})

            if mtype == "create":
                old_room = meta.get("room")
                if old_room and old_room in ROOMS:
                    ROOMS[old_room]["clients"].discard(ws)

                code = _gen_room_code()
                ROOMS[code] = {"clients": {ws}}
                meta["room"] = code
                meta["slot"] = 0
                await _send_json(ws, {"type": "created", "room": code, "player": 0})

            elif mtype == "join":
                code = str(msg.get("room", "")).strip()
                room = ROOMS.get(code)
                if not room:
                    await _send_json(ws, {"type": "error", "message": f"Room {code} not found"})
                    continue
                if len(room["clients"]) >= 2:
                    await _send_json(ws, {"type": "error", "message": f"Room {code} is full"})
                    continue

                old_room = meta.get("room")
                if old_room and old_room in ROOMS:
                    ROOMS[old_room]["clients"].discard(ws)

                room["clients"].add(ws)
                meta["room"] = code
                meta["slot"] = 1
                await _send_json(ws, {"type": "ready", "room": code, "player": 1})
                for peer in list(room["clients"]):
                    if peer is not ws:
                        await _send_json(peer, {"type": "ready", "room": code, "player": 0})

            else:
                code = meta.get("room")
                slot = meta.get("slot")
                if not code or code not in ROOMS:
                    await _send_json(ws, {"type": "error", "message": "Not in a room"})
                    continue

                outgoing = dict(msg)
                if "player" not in outgoing and slot is not None:
                    outgoing["player"] = slot
                await _broadcast(code, outgoing, exclude=ws)

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        meta = CONN_META.pop(ws, None)
        if meta:
            code = meta.get("room")
            if code and code in ROOMS:
                ROOMS[code]["clients"].discard(ws)
                await _broadcast(code, {"type": "peer_left"}, exclude=ws)
                if not ROOMS[code]["clients"]:
                    del ROOMS[code]


async def main():
    port = int(os.environ.get("PORT", "8765"))
    print(f"Pen Fight relay running on ws://0.0.0.0:{port}", flush=True)
    async with websockets.serve(_handle_client, "0.0.0.0", port):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
