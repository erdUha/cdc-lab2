import json
import os
import threading
import time
import urllib.parse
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

kv_store = {}
kv_counter = {}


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


def vc_leq(x, y):
    for node in x.keys() | y.keys():
        if x.get(node, 0) > y.get(node, 0):
            return False
    return True


def merge_version(key, incoming):
    versions = kv_store.get(key, [])
    inc_vc = incoming["vc"]

    # skip if we already have this version or a newer one
    for cur in versions:
        if vc_leq(inc_vc, cur["vc"]):
            return

    # drop versions made obsolete by incoming, keep concurrent ones
    kept = [cur for cur in versions if not vc_leq(cur["vc"], inc_vc)]
    kept.append({"value": incoming["value"], "vc": dict(inc_vc)})
    kv_store[key] = kept


def send_to_peer(peer, path, payload):
    url = f"http://{peer}{path}"
    data = json.dumps(payload).encode()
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
        if self.path.startswith("/kv/"):
            key = urllib.parse.unquote(self.path[4:])
            with lock:
                versions = [
                    {"value": v["value"], "vc": dict(v["vc"])}
                    for v in kv_store.get(key, [])
                ]
            return self.reply(200, {"versions": versions})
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
                threading.Thread(
                    target=send_to_peer, args=(peer, "/peer", msg), daemon=True
                ).start()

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

        if self.path == "/kv_peer":
            data = self.body()
            with lock:
                merge_version(data["key"], data["version"])
            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = urllib.parse.unquote(self.path[4:])
            payload = self.body()
            context = payload.get("context") or {}

            with lock:
                new_vc = {k: v for k, v in context.items() if v > 0}
                # never reuse a counter for the same key on this node
                next_count = max(new_vc.get(NODE_ID, 0), kv_counter.get(key, 0)) + 1
                kv_counter[key] = next_count
                new_vc[NODE_ID] = next_count

                ver = {"value": payload["value"], "vc": new_vc}
                merge_version(key, ver)

            for peer in PEERS:
                threading.Thread(
                    target=send_to_peer,
                    args=(peer, "/kv_peer", {"key": key, "version": ver}),
                    daemon=True,
                ).start()

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
