import time
import requests
import pytest

NODES = {
    0: "http://localhost:5001",
    1: "http://localhost:5002",
    2: "http://localhost:5003",
    3: "http://localhost:5004",
}

def reset_cluster(active_ports):
    for url in active_ports:
        try:
            requests.post(f"{url}/reset", timeout=2)
        except requests.exceptions.RequestException:
            pass
    time.sleep(0.3)

def test_baseline_causal_ordering():
    base_nodes = [NODES[0], NODES[1], NODES[2]]
    reset_cluster(base_nodes)

    requests.post(f"{NODES[0]}/send", json={"text": "Deploy now?"})
    time.sleep(0.5)

    requests.post(f"{NODES[1]}/send", json={"text": "No, wait!"})
    time.sleep(0.5)

    state_n3_early = requests.get(f"{NODES[2]}/state").json()
    assert len(state_n3_early["queue"]) == 1, "Node 3 failed to buffer out-of-order reply"
    assert len(state_n3_early["delivered"]) == 0, "Node 3 delivered reply too early"

    time.sleep(4.2)
    state_n3_final = requests.get(f"{NODES[2]}/state").json()
    texts = [m["text"] for m in state_n3_final["delivered"]]
    assert texts == ["Deploy now?", "No, wait!"], f"Wrong causal order: {texts}"

def test_mod1_fourth_node_scaling():
    try:
        res = requests.get(f"{NODES[3]}/state", timeout=2)
        assert res.status_code == 200
    except requests.exceptions.RequestException:
        pytest.fail("Modification 1 incomplete: Node 4 is not reachable on port 5004")

    all_nodes = [NODES[0], NODES[1], NODES[2], NODES[3]]
    reset_cluster(all_nodes)

    requests.post(f"{NODES[3]}/send", json={"text": "Hello from Node 4"})
    time.sleep(1.0)

    state_n1 = requests.get(f"{NODES[0]}/state").json()
    assert len(state_n1["vc"]) == 4, f"Expected 4D vector clock, got {state_n1['vc']}"
    assert state_n1["vc"][3] == 1, "Node 1 did not increment Node 4's clock entry"

def test_mod2_total_causal_ordering():
    active = [NODES[0], NODES[1], NODES[2]]
    if _is_node4_up():
        active.append(NODES[3])
    reset_cluster(active)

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

    requests.post(f"{NODES[2]}/peer_receive", json=msg_from_1)
    requests.post(f"{NODES[2]}/peer_receive", json=msg_from_0)
    time.sleep(0.3)

    delivered = requests.get(f"{NODES[2]}/state").json()["delivered"]
    texts = [m["text"] for m in delivered]
    assert texts == ["Concurrent A", "Concurrent B"], (
        f"Modification 2 incomplete: Concurrent messages not tie-broken by sender_id ({texts})"
    )

def test_mod3_drop_packet_recovery():
    active = [NODES[0], NODES[1], NODES[2]]
    if _is_node4_up():
        active.append(NODES[3])
    reset_cluster(active)

    requests.post(f"{NODES[0]}/send", json={"text": "First message"})
    time.sleep(0.3)

    msg_2 = {
        "sender_id": 0,
        "sender_name": "Node 1",
        "text": "Second message",
        "vc": [2, 0, 0, 0][:len(active)],
    }
    requests.post(f"{NODES[2]}/peer_receive", json=msg_2)

    time.sleep(7.5)
    state_n3 = requests.get(f"{NODES[2]}/state").json()
    texts = [m["text"] for m in state_n3["delivered"]]
    assert "First message" in texts and "Second message" in texts, (
        "Modification 3 incomplete: Node 3 stalled and never recovered the missing message"
    )

def _is_node4_up():
    try:
        return requests.get(f"{NODES[3]}/state", timeout=1).status_code == 200
    except Exception:
        return False
