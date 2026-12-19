import asyncio
import json
import random
import string
import websockets

ROOMS = {}


def make_code():
    while True:
        code = "".join(random.choices(string.digits, k=4))
        if code not in ROOMS:
            return code


async def send_json(ws, data):
    await ws.send(json.dumps(data))


async def notify_others(room_code, sender, data):
    for other in list(ROOMS.get(room_code, [])):
        if other is sender:
            continue
        try:
            await send_json(other, data)
        except Exception:
            pass


async def handler(ws):
    room_code = None
    intentional_leave = False
    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            if not isinstance(msg, dict):
                continue
            mtype = msg.get("type")

            if mtype == "create":
                room_code = make_code()
                ROOMS[room_code] = [ws]
                await send_json(ws, {"type": "created", "room": room_code, "player": 0})

            elif mtype == "join":
                code = str(msg.get("room", "")).strip()
                members = ROOMS.get(code)
                if not members:
                    await send_json(ws, {"type": "error", "message": "Room not found"})
                elif len(members) >= 2:
                    await send_json(ws, {"type": "error", "message": "Room is full"})
                else:
                    room_code = code
                    members.append(ws)
                    await send_json(members[0], {"type": "ready", "room": code, "player": 0})
                    await send_json(members[1], {"type": "ready", "room": code, "player": 1})

            elif mtype == "leave":
                # Explicit quit — opponent gets forfeit / "chickened out"
                intentional_leave = True
                if room_code and room_code in ROOMS:
                    await notify_others(room_code, ws, {"type": "peer_left", "reason": "quit"})
                    members = ROOMS.get(room_code, [])
                    if ws in members:
                        members.remove(ws)
                    if not members:
                        del ROOMS[room_code]
                    room_code = None
                try:
                    await ws.close()
                except Exception:
                    pass
                break

            elif mtype in ("round_start", "pick", "cap_toggle", "shot", "settle", "rematch"):
                # Forward full payload (settle needs player/seq/out/sd_stage)
                if room_code:
                    await notify_others(room_code, ws, msg)

    except websockets.ConnectionClosed:
        pass
    finally:
        if room_code and room_code in ROOMS:
            members = ROOMS[room_code]
            if ws in members:
                members.remove(ws)
            # Unexpected drop (crash, network, battery) — not a clean quit
            if not intentional_leave:
                for other in list(members):
                    try:
                        await send_json(other, {"type": "peer_left", "reason": "drop"})
                    except Exception:
                        pass
            if not members:
                del ROOMS[room_code]


async def main():
    async with websockets.serve(handler, "0.0.0.0", 8765):
        print("Pen Fight relay running on ws://0.0.0.0:8765")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
