import time
import requests
import pytest

# =====================================================================
# Cluster Node Endpoints (Mapped from Docker internal ports to host ports)
# =====================================================================
NODES = {
    0: "http://localhost:5001",  # Node 1 (Canada)
    1: "http://localhost:5002",  # Node 2 (Romania)
    2: "http://localhost:5003",  # Node 3 (Japan)
    3: "http://localhost:5004",  # Node 4 (Brasil - added in Exercise 1)
}


def reset_cluster(active_ports):
    """Sends a /reset request to each active node and waits briefly for state to clear."""
    for url in active_ports:
        try:
            requests.post(f"{url}/reset", timeout=2)
        except requests.exceptions.RequestException:
            pass
    time.sleep(0.3)


def _is_node4_up():
    """Helper check to see whether the optional 4th node (port 5004) is running."""
    try:
        return requests.get(f"{NODES[3]}/state", timeout=1).status_code == 200
    except Exception:
        return False


# =====================================================================
# Baseline Test: Causal Buffering & Hold-Back Queue
# =====================================================================
def test_baseline_causal_ordering():
    """
    Verifies that Node 3 buffers a causally dependent reply from Node 2
    until Node 1's delayed original message (4.0s delay) arrives.
    """
    base_nodes = [NODES[0], NODES[1], NODES[2]]
    reset_cluster(base_nodes)

    # 1. Node 1 sends the initial message (delayed by 4s to Node 3)
    requests.post(f"{NODES[0]}/send", json={"text": "Deploy now?"})
    time.sleep(0.5)

    # 2. Node 2 receives Node 1's message and sends a causally dependent reply
    requests.post(f"{NODES[1]}/send", json={"text": "No, wait!"})
    time.sleep(0.5)

    # 3. Before the 4s delay expires, Node 3 must hold Node 2's reply in its queue
    state_n3_early = requests.get(f"{NODES[2]}/state").json()
    assert len(state_n3_early["queue"]) == 1, "Node 3 failed to buffer out-of-order reply"
    assert len(state_n3_early["delivered"]) == 0, "Node 3 delivered reply too early"

    # 4. After the 4s delay passes, Node 3 delivers both messages in causal order
    time.sleep(4.2)
    state_n3_final = requests.get(f"{NODES[2]}/state").json()
    texts = [m["text"] for m in state_n3_final["delivered"]]
    assert texts == ["Deploy now?", "No, wait!"], f"Wrong causal order: {texts}"


# =====================================================================
# Exercise 1: Dynamic Scaling to 4 Nodes
# =====================================================================
def test_mod1_fourth_node_scaling():
    """
    Verifies that Node 4 (port 5004) is reachable and all nodes sync
    a 4-element Vector Clock.
    """
    try:
        res = requests.get(f"{NODES[3]}/state", timeout=2)
        assert res.status_code == 200
    except requests.exceptions.RequestException:
        pytest.fail("Exercise 1 incomplete: Node 4 is not reachable on port 5004")

    all_nodes = [NODES[0], NODES[1], NODES[2], NODES[3]]
    reset_cluster(all_nodes)

    # Send a message from Node 4 and check that Node 1 updates index 3 of its VC
    requests.post(f"{NODES[3]}/send", json={"text": "Hello from Node 4"})
    time.sleep(1.0)

    state_n1 = requests.get(f"{NODES[0]}/state").json()
    assert len(state_n1["vc"]) == 4, f"Expected 4D vector clock, got {state_n1['vc']}"
    assert state_n1["vc"][3] == 1, "Node 1 did not increment Node 4's clock entry"


# =====================================================================
# Exercise 2: Total Causal Ordering / Deterministic Tie-Breaking
# =====================================================================
def test_mod2_total_causal_ordering():
    """
    Verifies that concurrent messages arriving out of sender_id order
    are deterministically tie-broken by sender_id.
    """
    active = [NODES[0], NODES[1], NODES[2]]
    if _is_node4_up():
        active.append(NODES[3])
    reset_cluster(active)

    # Craft two concurrent messages: [0, 1, 0...] from Node 2 and [1, 0, 0...] from Node 1
    msg_from_1 = {
        "sender_id": 1,
        "sender_name": "Node 2",
        "text": "Concurrent B",
        "vc": [0, 1, 0, 0][:len(active)],
    }
    msg_from_0 = {
        "sender_id": 0,
        "sender_name": "Node 1",
        "text": "Concurrent A",
        "vc": [1, 0, 0, 0][:len(active)],
    }

    # Deliver Node 2's message first, then Node 1's message
    requests.post(f"{NODES[2]}/peer_receive", json=msg_from_1)
    requests.post(f"{NODES[2]}/peer_receive", json=msg_from_0)
    time.sleep(0.3)

    # Node 3 must sort them deterministically so sender_id 0 appears before sender_id 1
    delivered = requests.get(f"{NODES[2]}/state").json()["delivered"]
    texts = [m["text"] for m in delivered]
    assert texts == ["Concurrent A", "Concurrent B"], (
        f"Exercise 2 incomplete: Concurrent messages not tie-broken by sender_id ({texts})"
    )


# =====================================================================
# Anti-Entropy / Dropped Packet Recovery
# =====================================================================
def test_mod3_drop_packet_recovery():
    """
    Simulates a dropped packet from Node 1 (seq 1 never reaches Node 3)
    followed by seq 2 arriving at Node 3. Verifies that Node 3's background
    anti-entropy loop fetches the missing message from peers after >5 seconds.
    """
    active = [NODES[0], NODES[1], NODES[2]]
    if _is_node4_up():
        active.append(NODES[3])
    reset_cluster(active)

    # 1. Node 1 sends its first message (takes 4s to reach Node 3)
    requests.post(f"{NODES[0]}/send", json={"text": "First message"})
    time.sleep(0.3)

    # 2. Directly inject message #2 ([2, 0, 0...]) into Node 3 before #1 arrives
    msg_2 = {
        "sender_id": 0,
        "sender_name": "Node 1",
        "text": "Second message",
        "vc": [2, 0, 0, 0][:len(active)],
    }
    requests.post(f"{NODES[2]}/peer_receive", json=msg_2)

    # 3. Wait > 5s for anti-entropy recovery to fetch missing history and flush queue
    time.sleep(7.5)
    state_n3 = requests.get(f"{NODES[2]}/state").json()
    texts = [m["text"] for m in state_n3["delivered"]]
    assert "First message" in texts and "Second message" in texts, (
        "Anti-entropy recovery failed: Node 3 stalled and never recovered the missing message"
    )
