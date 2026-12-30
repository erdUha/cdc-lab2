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
vc = {NODE_ID: 0}
messages = []
seen_ids = set()
delivered_counts = {}
holdback = []


def can_deliver(msg):
    for node, count in msg.get("seen", {}).items():
        if delivered_counts.get(node, 0) < count:
            return False
    return True


def deliver(msg):
    global lamport
    lamport = max(lamport, msg["lamport"]) + 1
    for node, count in msg.get("vc", {}).items():
        vc[node] = max(vc.get(node, 0), count)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    messages.append({
        "text": msg["text"],
        "from": msg["from"],
        "lamport": msg["lamport"],
        "vc": msg["vc"],
    })
    sender = msg["from"]
    delivered_counts[sender] = delivered_counts.get(sender, 0) + 1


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
            # keep retrying if the network is cut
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
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
                msg_vc = dict(vc)
                msg_seen = dict(delivered_counts)
                msg_id = str(uuid.uuid4())
                seen_ids.add(msg_id)
                msg = {
                    "id": msg_id,
                    "text": payload["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": msg_vc,
                    "seen": msg_seen,
                }
                messages.append({
                    "text": msg["text"],
                    "from": msg["from"],
                    "lamport": msg["lamport"],
                    "vc": msg["vc"],
                })
                delivered_counts[NODE_ID] = delivered_counts.get(NODE_ID, 0) + 1

            for peer in PEERS:
                threading.Thread(target=send_to_peer, args=(peer, msg), daemon=True).start()

            return self.reply(200, {"ok": True})

        if self.path == "/peer":
            msg = self.body()
            with lock:
                if msg["id"] in seen_ids:
                    return self.reply(200, {"ok": True})
                seen_ids.add(msg["id"])
                holdback.append(msg)

                # hold messages until all causally earlier messages are in our log
                progressed = True
                while progressed:
                    progressed = False
                    remaining = []
                    for pending in holdback:
                        if can_deliver(pending):
                            deliver(pending)
                            progressed = True
                        else:
                            remaining.append(pending)
                    holdback[:] = remaining

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
