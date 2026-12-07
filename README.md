# Lab: Causally Ordered Distributed Chat with Vector Clocks

Welcome to the Distributed Systems container lab! In this assignment, you will run a multi-node distributed chat cluster inside **GitHub Codespaces**, observe how network delays violate causal ordering, and extend the system to handle scaling, tie-breaking, packet loss, and runtime chaos controls.

---

## 1. Architecture Overview

The cluster consists of **3 regional chat servers** running in separate Docker containers connected over an internal bridge network:

* **Node 1 (`node0` — Port `5001`):** US-East region *(configured with an artificial **4.0-second outbound delay** to Node 3)*
* **Node 2 (`node1` — Port `5002`):** EU-Central region
* **Node 3 (`node2` — Port `5003`):** Asia-Pacific region

Each node exposes a web interface where you can post messages, view your node's current **Vector Clock**, and inspect the **Hold-Back Queue** (messages waiting for missing causal dependencies before being displayed).

---

## 2. Quick Start: Running the Demo in Codespaces

### Step 1: Launch the Cluster
Open the Codespaces terminal and start all three containers:
```bash
docker compose up --build
```

### Step 2: Open the Three Web Interfaces
1. Click the **Ports** tab in the bottom panel of VS Code / Codespaces.
2. Open the forwarded URLs for **Port `5001` (Node 1)**, **Port `5002` (Node 2)**, and **Port `5003` (Node 3)** in three browser tabs side-by-side.

### Step 3: Observe Causal Buffering in Action
1. In **Node 1 (`5001`)**, type: `"Should we deploy to production?"` and press **Enter**.
   * Notice it appears immediately on **Node 1** and **Node 2**, while **Node 3** has not received it yet due to the 4-second network delay.
2. Immediately switch to **Node 2 (`5002`)** and reply: `"NO! Wait!"`
3. Look at **Node 3 (`5003`)**:
   * Node 2's reply arrives at Node 3 *before* Node 1's original question!
   * Instead of displaying an answer before the question, Node 3 places `"NO! Wait!"` into its yellow **Hold-Back Queue** (`Msg VC: [1, 1, 0]` vs. `Local VC: [0, 0, 0]`).
   * Once Node 1's message finally arrives after 4 seconds, Node 3 delivers both messages in valid causal order.

---

## 3. Lab Tasks & Modifications

Once you understand the baseline behavior, implement the following **four modifications** in `app.py`, `templates/index.html`, and `docker-compose.yml`.

### Modification 1: Dynamic Scaling to 4 Nodes (20 pts)
Currently, `NUM_NODES = 3` is hardcoded in `app.py`.
* **Task:** Add a fourth service (`node3`, named `Node 4 (South America)`) on host port **`5004`** in `docker-compose.yml` and update all `PEERS` lists.
* **Requirement:** Remove the hardcoded `NUM_NODES = 3` in `app.py` so every node dynamically determines the cluster size from its environment configuration (e.g., `len(PEERS) + 1`). All nodes must display and sync a 4-element Vector Clock (`[0, 0, 0, 0]`).

### Modification 2: Total Causal Ordering / Tie-Breaking (25 pts)
Vector clocks order causally related events, but **concurrent** messages (e.g., `[1, 0, 0, 0]` and `[0, 1, 0, 0]`) can still appear in different orders on different nodes depending on network arrival time.
* **Task:** Enforce **Total Causal Ordering** so every node renders concurrent messages in the exact same deterministic order.
* **Hint:** Sort delivered messages using a deterministic key such as `(sum(msg["vc"]), msg["sender_id"])` while preserving causal precedence.

### Modification 3: Anti-Entropy / Dropped Packet Recovery (25 pts)
In the baseline code, if a message from Node 1 is completely dropped (never arrives), any message causally dependent on it will sit in Node 3's `hold_back_queue` forever.
* **Task:** Implement a background **anti-entropy / gossip recovery loop** that periodically checks if any message has been stuck in `hold_back_queue` for more than **5 seconds**.
* **Requirement:** When a message is stuck, query peers (e.g., via a `/history` endpoint) to fetch missing messages, deliver them in causal order, and ensure **no duplicate messages** ever appear in `delivered_messages`.

### Modification 4: Runtime Chaos UI Control (15 pts)
* **Task:** Add a numeric input box and button to `templates/index.html` allowing a user to change the outbound network delay (in seconds) **at runtime** without restarting the Docker containers.
* **Requirement:** Ensure updates to the delay value are thread-safe.

---

## 4. Running Automated Verification Tests

While your cluster is running (`docker compose up --build`), open a **second terminal tab** in Codespaces and run the test suite:

```bash
pytest -v
```

### Troubleshooting
* **Containers won't start or changes aren't showing up:** Press `Ctrl+C` in the terminal and run `docker compose up --build --force-recreate`.
* **Stale messages between tests:** Click **Reset All Nodes** in any browser window or restart the containers.
