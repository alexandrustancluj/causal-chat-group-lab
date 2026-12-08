import os
import time
import threading
import requests
from flask import Flask, request, jsonify, render_template

app = Flask(__name__)

# =====================================================================
# 1. Node Configuration & Dynamic Cluster Sizing
# =====================================================================
NODE_ID = int(os.environ.get("NODE_ID", 0))
NODE_NAME = os.environ.get("NODE_NAME", f"Node {NODE_ID}")
PEERS = [p for p in os.environ.get("PEERS", "").split(",") if p]

# Dynamically compute total cluster size (peers + self) instead of hardcoding 3
NUM_NODES = len(PEERS) + 1

# =====================================================================
# 2. Shared Distributed State & Thread Synchronization
# =====================================================================
vector_clock = [0] * NUM_NODES      # Tracks causal knowledge across all nodes
delivered_messages = []             # Ordered log of causally ready messages
hold_back_queue = []                # Buffer for out-of-order messages waiting on dependencies
lock = threading.Lock()             # Protects shared state across HTTP and background threads


# =====================================================================
# 3. Message Deduplication & Formatting Helpers
# =====================================================================
def msg_key(msg):
    """Builds a unique (sender_id, vector_clock) tuple to identify a message."""
    return (msg["sender_id"], tuple(msg["vc"]))


def is_known_message(msg):
    """Checks if a message has already been delivered or is currently buffered."""
    target = msg_key(msg)
    for m in delivered_messages:
        if msg_key(m) == target:
            return True
    for m in hold_back_queue:
        if msg_key(m) == target:
            return True
    return False


def strip_internal_fields(msg):
    """Returns a clean message dict without internal metadata (such as 'queued_at')."""
    return {
        "sender_id": msg["sender_id"],
        "sender_name": msg["sender_name"],
        "text": msg["text"],
        "vc": list(msg["vc"])
    }


# =====================================================================
# 4. Causal Ordering & Hold-Back Queue Logic
# =====================================================================
def can_deliver(msg_vc, local_vc, sender_id):
    """
    Evaluates the standard Vector Clock causal delivery rules:
    1. Expected next message from sender: msg_vc[sender_id] == local_vc[sender_id] + 1
    2. No unseen causal dependencies from other nodes: msg_vc[k] <= local_vc[k] for all k != sender_id
    """
    if msg_vc[sender_id] != local_vc[sender_id] + 1:
        return False
    for k in range(NUM_NODES):
        if k != sender_id and msg_vc[k] > local_vc[k]:
            return False
    return True


def process_hold_back_queue():
    """
    Iteratively scans the hold-back queue and releases any buffered messages
    whose causal dependencies have now been satisfied.
    """
    delivered_any = True
    while delivered_any:
        delivered_any = False
        # Iterate over a shallow copy so we can safely remove delivered items
        for msg in list(hold_back_queue):
            if can_deliver(msg["vc"], vector_clock, msg["sender_id"]):
                hold_back_queue.remove(msg)
                vector_clock[msg["sender_id"]] += 1
                delivered_messages.append(strip_internal_fields(msg))
                delivered_any = True  # Re-scan in case this delivery unblocks another message


def ingest_message(raw_msg):
    """
    Safely processes an incoming message (from a live broadcast or anti-entropy sync):
    - Drops duplicates or stale messages already reflected in the local vector clock
    - Delivers immediately if causal conditions are met
    - Otherwise buffers in hold_back_queue with a timestamp for timeout tracking
    """
    clean = strip_internal_fields(raw_msg)
    with lock:
        # Step 1: Ignore exact duplicates already delivered or queued
        if is_known_message(clean):
            return

        # Step 2: Ignore outdated messages whose sender sequence number we already passed
        if clean["vc"][clean["sender_id"]] <= vector_clock[clean["sender_id"]]:
            return

        # Step 3: Deliver if causally ready, otherwise hold back
        if can_deliver(clean["vc"], vector_clock, clean["sender_id"]):
            vector_clock[clean["sender_id"]] += 1
            delivered_messages.append(clean)
            process_hold_back_queue()
        else:
            queued_entry = dict(clean)
            queued_entry["queued_at"] = time.time()  # Start the 5s wait timer
            hold_back_queue.append(queued_entry)


# =====================================================================
# 5. Anti-Entropy Background Recovery Loop
# =====================================================================
def anti_entropy_loop():
    """
    Background daemon thread that prevents indefinite waiting in hold_back_queue:
    - Polls every 1 second to check if any message has waited > 5 seconds
    - Queries each peer's /history endpoint to pull missing causal ancestors
    - Feeds recovered messages through ingest_message() to unblock the queue
    """
    while True:
        time.sleep(1.0)
        needs_recovery = False
        now = time.time()

        # Check if any buffered message has exceeded the 5-second wait threshold
        with lock:
            for item in hold_back_queue:
                if now - item.get("queued_at", now) > 5.0:
                    needs_recovery = True
                    break

        if not needs_recovery:
            continue

        # Pull delivered message logs from all peers to fill the causal gap
        for peer_url in PEERS:
            try:
                resp = requests.get(f"{peer_url}/history", timeout=2)
                if resp.status_code == 200:
                    history = resp.json().get("delivered", [])
                    for past_msg in history:
                        ingest_message(past_msg)
            except Exception as e:
                print(f"Anti-entropy sync failed with {peer_url}: {e}")


# =====================================================================
# 6. Peer Broadcasting & Flask HTTP Endpoints
# =====================================================================
def broadcast_message(msg):
    """Asynchronously sends a newly created local message to all peer nodes."""
    for peer_url in PEERS:
        def send(url):
            # Simulate network latency when sending to Node 3 (container hostname 'node2')
            if "node2" in url and os.environ.get("DELAY_TO_NODE_2"):
                time.sleep(float(os.environ["DELAY_TO_NODE_2"]))
            try:
                requests.post(f"{url}/peer_receive", json=msg, timeout=5)
            except Exception as e:
                print(f"Failed to send to {url}: {e}")

        threading.Thread(target=send, args=(peer_url,), daemon=True).start()


@app.route("/")
def index():
    """Renders the web chat UI for this node."""
    return render_template("index.html", node_name=NODE_NAME)


@app.route("/state")
def get_state():
    """Returns current vector clock, delivered messages, and clean hold-back queue."""
    with lock:
        return jsonify({
            "vc": vector_clock,
            "delivered": delivered_messages,
            "queue": [strip_internal_fields(m) for m in hold_back_queue]
        })


@app.route("/history")
def get_history():
    """Exposes this node's delivered message history for peer anti-entropy recovery."""
    with lock:
        return jsonify({
            "node_id": NODE_ID,
            "vc": vector_clock,
            "delivered": list(delivered_messages)
        })


@app.route("/send", methods=["POST"])
def send_local():
    """Handles a new message posted locally by a user on this node."""
    text = request.json.get("text", "")
    with lock:
        vector_clock[NODE_ID] += 1
        msg = {
            "sender_id": NODE_ID,
            "sender_name": NODE_NAME,
            "text": text,
            "vc": list(vector_clock)
        }
        delivered_messages.append(msg)
    broadcast_message(msg)
    return jsonify({"status": "sent", "msg": msg})


@app.route("/peer_receive", methods=["POST"])
def peer_receive():
    """Receives a message broadcast from another peer node."""
    ingest_message(request.json)
    return jsonify({"status": "ok"})


@app.route("/reset", methods=["POST"])
def reset_local():
    """Clears local vector clock, delivered log, and hold-back queue."""
    with lock:
        vector_clock[:] = [0] * NUM_NODES
        delivered_messages.clear()
        hold_back_queue.clear()
    return jsonify({"status": "reset"})


@app.route("/reset_all", methods=["POST"])
def reset_all():
    """Resets local state and broadcasts a reset command to all peers."""
    reset_local()
    for peer_url in PEERS:
        try:
            requests.post(f"{peer_url}/reset", timeout=2)
        except Exception:
            pass
    return jsonify({"status": "all_reset"})


# Launch the background anti-entropy recovery loop on startup
threading.Thread(target=anti_entropy_loop, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
