import asyncio
import os
from urllib.parse import urlparse, parse_qs
import websockets

USERS = {
    "StarUnion": "kurairengo010105",
    "culkylody31": "culkyhah55",
}

CONNECTED = {}  # ws -> username


async def broadcast(message):
    if not CONNECTED:
        return
    await asyncio.gather(
        *(ws.send(message) for ws in list(CONNECTED.keys())),
        return_exceptions=True,
    )


async def handler(websocket):
    # Read username and password directly from URL: wss://your-app.onrender.com/?u=StarUnion&p=...
    parsed = urlparse(websocket.request.path)
    params = parse_qs(parsed.query)
    user = params.get("u", [""])[0]
    pwd = params.get("p", [""])[0]

    if user not in USERS or USERS[user] != pwd:
        await websocket.send("[!] Access denied: invalid username or password.")
        await websocket.close()
        return

    CONNECTED[websocket] = user
    await websocket.send(f"*** Connected as [{user}]. Type a message and press Enter. ***")
    await broadcast(f"*** {user} joined the chat ***")

    try:
        async for message in websocket:
            text = message.strip()
            if text:
                await broadcast(f"{user}: {text}")
    except websockets.ConnectionClosed:
        pass
    finally:
        CONNECTED.pop(websocket, None)
        await broadcast(f"*** {user} left the chat ***")


async def health_check(connection, request):
    # Respond to regular HTTP requests (e.g., UptimeRobot) so the service stays awake
    if request.headers.get("Upgrade", "").lower() != "websocket":
        return connection.respond(200, "Chat server online\n")
    return None


async def main():
    port = int(os.environ.get("PORT", 8080))
    async with websockets.serve(handler, "0.0.0.0", port, process_request=health_check):
        print(f"Chat server listening on port {port}")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
