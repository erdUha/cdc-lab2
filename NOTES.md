# Notes

Team: Yerden Kenzhebayev

**How to run my image:**

Each container listens on port `8000` and reads `NODE_ID` and `PEERS` from environment variables. To start a three-node cluster from the published image:

```bash
docker network create lab2-net
docker run -d --name node-a --network lab2-net -p 8001:8000 -e NODE_ID=node-a -e PEERS=node-b:8000,node-c:8000 ghcr.io/erduha/cdc-lab2:51e4961ac0d5e8bf7e4080cb4b1864bbfc15dbd7
docker run -d --name node-b --network lab2-net -p 8002:8000 -e NODE_ID=node-b -e PEERS=node-a:8000,node-c:8000 ghcr.io/erduha/cdc-lab2:51e4961ac0d5e8bf7e4080cb4b1864bbfc15dbd7
docker run -d --name node-c --network lab2-net -p 8003:8000 -e NODE_ID=node-c -e PEERS=node-a:8000,node-b:8000 ghcr.io/erduha/cdc-lab2:51e4961ac0d5e8bf7e4080cb4b1864bbfc15dbd7
```

**One design decision and why:**

All in-memory state is protected by a single `threading.Lock`, while peer replication runs in background daemon threads with a 1-second HTTP timeout (`urllib.request`) and a `0.2`-second retry loop so client requests (`/say` and `PUT /kv/<key>`) return immediately even during a network partition. For Chandy-Lamport snapshots, each peer uses a dedicated FIFO `queue.Queue` worker thread instead of spawning one thread per request so snapshot markers never overtake in-flight transfers on the same channel.

**One bug I had, how I found it, and a link to the commit that fixed it:**

In Part 1, the containers exited right after startup and failed the `GET /health` check in `./test.sh -k part1` because Ubuntu 24.04 installs `python3` without a `python` symlink, causing `CMD ["python", "node.py"]` to fail. Checking the container logs printed by `cluster.py` pointed directly to the missing `python` binary, and changing the entrypoint to `CMD ["python3", "node.py"]` fixed it: https://github.com/erdUha/cdc-lab2/commit/a5cb730de3db42991de94008d5a5edfae67ca176
