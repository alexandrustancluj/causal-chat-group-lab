# Causally ordered distributed chat cluster with vector clocks

In this assignment, you will run a multi-node distributed chat cluster inside **Codespaces**, observe how network delays violate causal ordering, and extend the system to handle scaling, tie-breaking, packet loss, and runtime chaos controls.

---

## 1. Architecture

The cluster consists of **3 regional chat servers** running in separate Docker containers connected over an internal bridge network:

* **Node 1 (`node0` — Port `5001`):** Canada *(configured with a 4-second outbound delay to Node 3)*
* **Node 2 (`node1` — Port `5002`):** Romania
* **Node 3 (`node2` — Port `5003`):** Japan

Each node exposes a web interface where you can post messages, view your node's current **Vector Clock**, and inspect the **Hold-Back Queue** (messages waiting for missing causal dependencies before being displayed).

---

## 2. Running the demo in Codespaces

### Step 1: Launch the cluster
Open the Codespaces terminal and start all three containers:
```bash
docker compose up --build
```

### Step 2: Open the 3 web interfaces
1. Click the **Ports** tab in the bottom panel of VS Code / Codespaces.
2. Open the forwarded URLs for **Port `5001` (Node 1)**, **Port `5002` (Node 2)**, and **Port `5003` (Node 3)** in three browser tabs side-by-side.

### Step 3: Observe causal buffering
1. In **Node 1 (`5001`)**, type: `"Should we deploy to production?"` and press **Enter**.
   * Notice it appears immediately on **Node 1** and **Node 2**, while **Node 3** has not received it yet due to the 4-second network delay.
2. Immediately switch to **Node 2 (`5002`)** and reply: `"NO! Wait!"`
3. Look at **Node 3 (`5003`)**:
   * Node 2's reply arrives at Node 3 *before* Node 1's original question!
   * Instead of displaying an answer before the question, Node 3 places `"NO! Wait!"` into its yellow **Hold-Back Queue** (`Msg VC: [1, 1, 0]` vs. `Local VC: [0, 0, 0]`).
   * Once Node 1's message finally arrives after 4 seconds, Node 3 delivers both messages in valid causal order.

---

### Use Case 1: Single-Node Network Disconnection (Demonstrating Causal Waiting)

In addition to artificial delays, you can simulate a real **network partition** by temporarily disconnecting a container from the `lab_default` Docker bridge network. This demonstrates how **Node 3 (`node2`)** holds causally dependent messages in its **Hold-Back Queue** while missing an earlier message.

#### 1. Verify Running Containers on `lab_default`
Open a second terminal tab in Codespaces and confirm the container names attached to `lab_default`:
```bash
docker ps --filter "network=lab_default" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```
*(You will see `lab-node0-1`, `lab-node1-1`, and `lab-node2-1`.)*

#### 2. Disconnect Node 3 (`lab-node2-1`) from `lab_default`
Isolate `lab-node2-1` from the internal bridge network so peer-to-peer `/peer_receive` broadcasts cannot reach it (your browser can still view Port `5003` via host port mapping):
```bash
docker network disconnect lab_default lab-node2-1
```

#### 3. Create a Causal Chain While Node 3 is Partitioned
1. Click **Reset All Nodes** in the web UI so all Vector Clocks start at `[0, 0, 0]`.
2. On **Node 1 (`5001`)**, send message $M_1$: `"Opening database migration..."`
   * Node 1 updates its clock to `[1, 0, 0]` and delivers $M_1$ to **Node 2 (`5002`)**.
   * Node 1's broadcast to **Node 3 (`5003`)** fails because `lab-node2-1` is disconnected from `lab_default`.
3. Reconnect **Node 3 (`lab-node2-1`)** to `lab_default`:
   ```bash
   docker network connect lab_default lab-node2-1
   ```
4. Immediately on **Node 2 (`5002`)**, send a causal reply $M_2$: `"Migration complete!"`
   * Because Node 2 already delivered $M_1$, it stamps $M_2$ with `VC: [1, 1, 0]`.

#### 4. Observe Causal Waiting on Node 3 (`5003`)
* **Hold-Back Queue (`Waiting`):** Node 3 receives $M_2$ (`Msg VC: [1, 1, 0]`), compares it against its own `Local VC: [0, 0, 0]`, and sees that $M_2$ depends on Node 1's missing message (`msg_vc[0] = 1 > local_vc[0] = 0`).
* Node 3 refuses to display `"Migration complete!"` out of order and places it in the **Hold-Back Queue**.
* **Why it stays waiting (and how Modification 3 solves it):** Because $M_1$ was dropped during the disconnection, Node 3 will continue waiting indefinitely in the baseline implementation—illustrating why **Modification 3 (Anti-Entropy / Dropped Packet Recovery)** is needed to fetch missing causal history from peers (`node0` or `node1`) and unblock the queue.

---

### Use Case 2: Multi-Node Staggered Partition (Disconnecting & Reconnecting 2 Nodes)

This more advanced scenario partitions **two nodes (`lab-node1-1` and `lab-node2-1`)** from `lab_default` at overlapping intervals to create a **multi-hop causal chain** ($M_1 \rightarrow M_2 \rightarrow M_3 \rightarrow M_4$) and demonstrates how multiple messages queue up on a lagging node until all transitive dependencies are satisfied.

#### 1. Reset and Isolate Both Node 2 (`lab-node1-1`) and Node 3 (`lab-node2-1`)
1. Click **Reset All Nodes** so all Vector Clocks reset to `[0, 0, 0]`.
2. Disconnect **both** `lab-node1-1` and `lab-node2-1` from `lab_default`:
   ```bash
   docker network disconnect lab_default lab-node1-1
   docker network disconnect lab_default lab-node2-1
   ```
3. *(Optional)* Verify with `docker ps --filter "network=lab_default"` that only `lab-node0-1` remains attached to `lab_default`.

#### 2. Step-by-Step Staggered Reconnection & Messaging
1. **Node 1 (`5001`) sends $M_1$ (while isolated):**
   * Type `"Step 1: Lock acquired"` on **Node 1 (`5001`)**.
   * Node 1 updates its clock to `[1, 0, 0]`. Neither Node 2 nor Node 3 receives $M_1$.
2. **Reconnect Node 2 (`lab-node1-1`) to `lab_default`, and Node 1 sends $M_2$:**
   ```bash
   docker network connect lab_default lab-node1-1
   ```
   * On **Node 1 (`5001`)**, type `"Step 2: Writing records"` (stamps `VC: [2, 0, 0]`).
   * **Observe Node 2 (`5002`):** Node 2 receives $M_2$ (`[2, 0, 0]`), sees its own clock is `[0, 0, 0]`, and places $M_2$ into its **Hold-Back Queue** because `msg_vc[0] = 2 != local_vc[0] + 1` (it is missing $M_1$ with `[1, 0, 0]`).
3. **Reconnect Node 3 (`lab-node2-1`) to `lab_default`, and Node 2 sends a local message $M_3$:**
   ```bash
   docker network connect lab_default lab-node2-1
   ```
   * While $M_2$ is still waiting in Node 2's queue, send $M_3$: `"Step 3: Node 2 health check"` from **Node 2 (`5002`)**.
   * Node 2 increments its own component (`VC: [0, 1, 0]`) and broadcasts $M_3$ to **Node 1** and **Node 3**.
   * **Observe Node 1 (`5001`):** Node 1 (`[2, 0, 0]`) delivers $M_3$ (`[0, 1, 0]`) immediately (`VC: [2, 1, 0]`) because $M_3$ is concurrent with $M_1$ and $M_2$.
   * **Observe Node 3 (`5003`):** Node 3 (`[0, 0, 0]`) also delivers $M_3$ (`[0, 1, 0]`) immediately (`VC: [0, 1, 0]`), proving that concurrent messages from a reconnected node are not blocked by missing messages from another sender (`node0`).
4. **Trigger a Causally Dependent Message $M_4$ from Node 1 (`5001`):**
   * Now that Node 1's clock is `[2, 1, 0]`, send $M_4$: `"Step 4: Commit transaction"` from **Node 1 (`5001`)** (`VC: [3, 1, 0]`).
   * **Observe Node 3 (`5003`):** Node 3 receives $M_4$ (`[3, 1, 0]`) while its local clock is `[0, 1, 0]`. Even though Node 3 has already seen Node 2's message (`local_vc[1] == 1`), it holds $M_4$ in its **Hold-Back Queue** because it is missing $M_1$ (`[1, 0, 0]`) and $M_2$ (`[2, 0, 0]`) from Node 1.

#### Key Takeaways from Use Case 2
* **Per-Sender Sequence Tracking:** A node buffers any message where `msg_vc[sender] > local_vc[sender] + 1` (e.g., Node 2 holding `[2, 0, 0]` while missing `[1, 0, 0]`).
* **Independence of Concurrent Branches:** Reconnecting two nodes shows that causal waiting only blocks messages on a **dependent causal path**—concurrent messages from Node 2 (`[0, 1, 0]`) still deliver immediately on Node 3 even while Node 1's causal chain (`[1, 0, 0] -> [2, 0, 0] -> [3, 1, 0]`) remains blocked in the **Hold-Back Queue**.

---

## 3. Tasks & exercises

Once you understand the baseline behavior, implement the following **four modifications** in `app.py`, `templates/index.html`, and `docker-compose.yml`.

### Exercise 1: Dynamic Scaling to 4 Nodes
Currently, `NUM_NODES = 3` is hardcoded in `app.py`.
* **Task:** Add a fourth service (`node3`, named `Node 4 (Brasil)`) on host port **`5004`** in `docker-compose.yml` and update all `PEERS` lists.
* **Requirement:** Remove the hardcoded `NUM_NODES = 3` in `app.py` so every node dynamically determines the cluster size from its environment configuration (e.g., `len(PEERS) + 1`). All nodes must display and sync a 4-element Vector Clock (`[0, 0, 0, 0]`).

### Exercise 2: Total Causal Ordering / Tie-Breaking
Vector clocks order causally related events, but **concurrent** messages (e.g., `[1, 0, 0, 0]` and `[0, 1, 0, 0]`) can still appear in different orders on different nodes depending on network arrival time.
* **Task:** Enforce **Total Causal Ordering** so every node renders concurrent messages in the exact same deterministic order.
* **Hint:** Sort delivered messages using a deterministic key such as `(sum(msg["vc"]), msg["sender_id"])` while preserving causal precedence.

### Exercise 3: Anti-Entropy / Dropped Packet Recovery
In the baseline code, if a message from Node 1 is completely dropped (never arrives), any message causally dependent on it will sit in Node 3's `hold_back_queue` forever.
* **Task:** Implement a background **anti-entropy / gossip recovery loop** that periodically checks if any message has been stuck in `hold_back_queue` for more than **5 seconds**.
* **Requirement:** When a message is stuck, query peers (e.g., via a `/history` endpoint) to fetch missing messages, deliver them in causal order, and ensure **no duplicate messages** ever appear in `delivered_messages`.

### Exercise 4: Runtime Chaos UI Control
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
