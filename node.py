import json
import os
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [p for p in os.environ.get("PEERS", "").split(",") if p]

lock = threading.Lock()
lamport = 0
messages = []
seen_ids = set()


def send_to_peer(peer, msg):
    url = f"http://{peer}/peer"
    data = json.dumps(msg).encode()
    while True:
        try:
            req = urllib.request.Request(
                url,
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except Exception:
            # peer might be unreachable during a network cut, keep retrying
            time.sleep(0.2)


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                return self.reply(200, {"messages": list(messages)})
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport
        if self.path == "/say":
            payload = self.body()
            with lock:
                lamport += 1
                msg_id = str(uuid.uuid4())
                seen_ids.add(msg_id)
                msg = {
                    "id": msg_id,
                    "text": payload["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                }
                messages.append({
                    "text": msg["text"],
                    "from": msg["from"],
                    "lamport": msg["lamport"],
                })

            for peer in PEERS:
                threading.Thread(target=send_to_peer, args=(peer, msg), daemon=True).start()

            return self.reply(200, {"ok": True})

        if self.path == "/peer":
            msg = self.body()
            with lock:
                # ignore duplicate deliveries from retries
                if msg["id"] in seen_ids:
                    return self.reply(200, {"ok": True})
                seen_ids.add(msg["id"])
                lamport = max(lamport, msg["lamport"]) + 1
                messages.append({
                    "text": msg["text"],
                    "from": msg["from"],
                    "lamport": msg["lamport"],
                })
            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
