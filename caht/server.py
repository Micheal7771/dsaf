import asyncio
import base64
import json
import os
import urllib.request
from urllib.parse import urlparse, parse_qs
import websockets

USERS = {
    "StarUnion": "kurairengo010105",
    "culkylody31": "culkyhah55",
}

GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")
REPO = "Micheal7771/dsaf"
HISTORY_PATH = "caht/history.json"
MAX_MESSAGES = 200

CONNECTED = {}  # ws -> username
HISTORY = []    # list of strings
FILE_SHA = None
SAVE_LOCK = asyncio.Lock()


def _gh_request(method, data=None):
    url = f"https://api.github.com/repos/{REPO}/contents/{HISTORY_PATH}"
    headers = {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "term-chat",
    }
    body = json.dumps(data).encode("utf-8") if data else None
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def load_history_sync():
    global HISTORY, FILE_SHA
    if not GITHUB_TOKEN:
        return
    try:
        res = _gh_request("GET")
        FILE_SHA = res.get("sha")
        raw = base64.b64decode(res.get("content", "")).decode("utf-8")
        HISTORY = json.loads(raw)
    except Exception as e:
        print(f"History load note: {e}")


def save_history_sync():
    global FILE_SHA
    if not GITHUB_TOKEN:
        return
    try:
        encoded = base64.b64encode(
            json.dumps(HISTORY[-MAX_MESSAGES:], ensure_ascii=False, indent=2).encode("utf-8")
        ).decode("ascii")
        payload = {
            "message": "Update chat history",
            "content": encoded,
        }
        if FILE_SHA:
            payload["sha"] = FILE_SHA
        res = _gh_request("PUT", payload)
        FILE_SHA = res.get("content", {}).get("sha", FILE_SHA)
    except Exception as e:
        print(f"History save error: {e}")


async def save_history():
    async with SAVE_LOCK:
        await asyncio.to_thread(save_history_sync)


async def broadcast(message):
    if not CONNECTED:
        return
    await asyncio.gather(
        *(ws.send(message) for ws in list(CONNECTED.keys())),
        return_exceptions=True,
    )


async def handler(websocket):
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

    if HISTORY:
        await websocket.send("--- Previous messages ---")
        for old_msg in HISTORY:
            await websocket.send(old_msg)
        await websocket.send("-------------------------")

    await broadcast(f"*** {user} joined the chat ***")

    try:
        async for message in websocket:
            text = message.strip()
            if text:
                formatted = f"{user}: {text}"
                HISTORY.append(formatted)
                if len(HISTORY) > MAX_MESSAGES:
                    del HISTORY[:-MAX_MESSAGES]
                await broadcast(formatted)
                asyncio.create_task(save_history())
    except websockets.ConnectionClosed:
        pass
    finally:
        CONNECTED.pop(websocket, None)
        await broadcast(f"*** {user} left the chat ***")


async def health_check(connection, request):
    if request.headers.get("Upgrade", "").lower() != "websocket":
        return connection.respond(200, "Chat server online\n")
    return None


async def main():
    await asyncio.to_thread(load_history_sync)
    port = int(os.environ.get("PORT", 8080))
    async with websockets.serve(handler, "0.0.0.0", port, process_request=health_check):
        print(f"Chat server listening on port {port} (loaded {len(HISTORY)} messages)")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
