import os
import time
import threading
import requests
from flask import Flask, request, jsonify, render_template

app = Flask(__name__)

NODE_ID = int(os.environ.get("NODE_ID", 0))
NODE_NAME = os.environ.get("NODE_NAME", f"Node {NODE_ID}")
PEERS = [p for p in os.environ.get("PEERS", "").split(",") if p]
NUM_NODES = 3

vector_clock = [0] * NUM_NODES
delivered_messages = []
hold_back_queue = []
lock = threading.Lock()


def can_deliver(msg_vc, local_vc, sender_id):
    """
    Causal delivery condition for Vector Clocks:
    1. msg_vc[sender_id] == local_vc[sender_id] + 1
    2. msg_vc[k] <= local_vc[k] for all other nodes k != sender_id
    """
    if msg_vc[sender_id] != local_vc[sender_id] + 1:
        return False
    for k in range(NUM_NODES):
        if k != sender_id and msg_vc[k] > local_vc[k]:
            return False
    return True


def process_hold_back_queue():
    """Releases any buffered messages whose causal dependencies are now met."""
    delivered_any = True
    while delivered_any:
        delivered_any = False
        for msg in list(hold_back_queue):
            if can_deliver(msg["vc"], vector_clock, msg["sender_id"]):
                hold_back_queue.remove(msg)
                vector_clock[msg["sender_id"]] += 1
                delivered_messages.append(msg)
                delivered_any = True


def broadcast_message(msg):
    """Broadcasts a message asynchronously to all peer containers."""
    for peer_url in PEERS:
        def send(url):
            if "node2" in url and os.environ.get("DELAY_TO_NODE_2"):
                time.sleep(float(os.environ["DELAY_TO_NODE_2"]))
            try:
                requests.post(f"{url}/peer_receive", json=msg, timeout=5)
            except Exception as e:
                print(f"Failed to send to {url}: {e}")

        threading.Thread(target=send, args=(peer_url,), daemon=True).start()


@app.route("/")
def index():
    return render_template("index.html", node_name=NODE_NAME)


@app.route("/state")
def get_state():
    with lock:
        return jsonify({
            "vc": vector_clock,
            "delivered": delivered_messages,
            "queue": hold_back_queue
        })


@app.route("/send", methods=["POST"])
def send_local():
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
    msg = request.json
    with lock:
        if can_deliver(msg["vc"], vector_clock, msg["sender_id"]):
            vector_clock[msg["sender_id"]] += 1
            delivered_messages.append(msg)
            process_hold_back_queue()
        else:
            hold_back_queue.append(msg)
    return jsonify({"status": "ok"})


@app.route("/reset", methods=["POST"])
def reset_local():
    with lock:
        vector_clock[:] = [0] * NUM_NODES
        delivered_messages.clear()
        hold_back_queue.clear()
    return jsonify({"status": "reset"})


@app.route("/reset_all", methods=["POST"])
def reset_all():
    reset_local()
    for peer_url in PEERS:
        try:
            requests.post(f"{peer_url}/reset", timeout=2)
        except Exception:
            pass
    return jsonify({"status": "all_reset"})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
