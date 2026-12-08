# Causally ordered chat cluster through vector clocks

In this assignment, you will run a multi-node distributed chat cluster inside **Codespaces**, observe how network delays and partitions affect causal ordering, and extend the system to handle scaling, tie-breaking, and runtime delay controls.

---

## 1. Architecture

The cluster consists of **3 regional chat servers** running in separate Docker containers connected over an internal bridge network (`net_default`):

* **Node 1 (`node0` — Port `5001`):** Canada *(configured with a X-second outbound delay to Node 3)*
* **Node 2 (`node1` — Port `5002`):** Romania
* **Node 3 (`node2` — Port `5003`):** Japan

Each node exposes a web interface where you can post messages, view your node's current **Vector Clock**, and inspect the **Hold-Back Queue** (messages waiting for missing causal dependencies before being displayed). The cluster also includes a **background anti-entropy recovery loop** that automatically syncs missing messages from peers (`/history`) if any message waits in the Hold-Back Queue for more than **Y seconds**.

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
1. In **Node 1 (`5001`)**, type: `"Should we order pizza next week?"` and press **Enter**.
   * Notice it appears immediately on **Node 1** and **Node 2**, while **Node 3** has not received it yet due to the 4-second network delay.
2. Immediately switch to **Node 2 (`5002`)** and reply: `"Yes, with extra cheese!"`
3. Look at **Node 3 (`5003`)**:
   * Node 2's reply arrives at Node 3 *before* Node 1's original question!
   * Instead of displaying an answer before the question, Node 3 places `"Yes, with extra cheese!"` into its yellow **Hold-Back Queue** (`Msg VC: [1, 1, 0]` vs. `Local VC: [0, 0, 0]`).
   * Once Node 1's message finally arrives after 4 seconds, Node 3 delivers both messages in valid causal order.

---

### Use Case 1: Single-Node Network Disconnection (Causal Waiting & Auto-Recovery)

In addition to artificial delays, you can simulate a real **network partition** by temporarily disconnecting a container from the `net_default` Docker bridge network. This demonstrates how **Node 3 (`node2`)** holds causally dependent messages in its **Hold-Back Queue** while missing an earlier message, and how the built-in anti-entropy loop recovers the missing message once reconnected.

#### 1. Verify Running Containers on `net_default`
Open a second terminal tab in Codespaces and confirm the container names attached to `net_default`:
```bash
docker ps --filter "network=net_default" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```
*(You will see `node0`, `node1`, and `node2`.)*

#### 2. Disconnect Node 3 (`node2`) from `net_default`
Isolate `node2` from the internal bridge network so peer-to-peer messages cannot reach it (your browser can still view Port `5003` via host port mapping):
```bash
docker network disconnect net_default node2
```

#### 3. Create a Causal Chain While Node 3 is Partitioned
1. Click **Reset All Nodes** in the web UI so all Vector Clocks start at `[0, 0, 0]`.
2. On **Node 1 (`5001`)**, send message $M_1$: `"Anyone free for a movie next week?"`
   * Node 1 updates its clock to `[1, 0, 0]` and delivers $M_1$ to **Node 2 (`5002`)**.
   * Node 1's message never reaches **Node 3 (`5003`)** because `node2` is disconnected from `net_default`.
3. Reconnect **Node 3 (`node2`)** to `net_default`:
   ```bash
   docker network connect net_default node2
   ```
4. Immediately on **Node 2 (`5002`)**, send a causal reply $M_2$: `"I'm in! What time?"`
   * Because Node 2 already delivered $M_1$, it stamps $M_2$ with `VC: [1, 1, 0]`.

#### 4. Observe Causal Waiting & Anti-Entropy Recovery on Node 3 (`5003`)
* **Immediate Buffering (`Hold-Back Queue`):** Node 3 receives $M_2$ (`Msg VC: [1, 1, 0]`), compares it against its own `Local VC: [0, 0, 0]`, and sees that $M_2$ depends on Node 1's missing question (`msg_vc[0] = 1 > local_vc[0] = 0`). Node 3 places `"I'm in! What time?"` in the **Hold-Back Queue**.
* **Automatic Recovery after ~5 Seconds:** Because $M_1$ was missed during the disconnection, $M_2$ waits in the Hold-Back Queue until the 5-second timeout triggers the background **anti-entropy loop**. Node 3 automatically fetches $M_1$ (`"Anyone free for a movie next week?"`) from its peers' `/history`, delivers $M_1$ first, and immediately releases $M_2$ in valid causal order without any duplicates.

---

### Use Case 2: Multi-Node Staggered Partition (Disconnecting & Reconnecting 2 Nodes)

This scenario disconnects **two nodes (`node1` and `node2`)** from `net_default` at overlapping intervals to create a **multi-step chat conversation** ($M_1 \rightarrow M_2 \rightarrow M_3 \rightarrow M_4$) and shows how messages queue up on lagging nodes until earlier messages are recovered.

#### 1. Reset and Isolate Both Node 2 (`node1`) and Node 3 (`node2`)
1. Click **Reset All Nodes** so all Vector Clocks reset to `[0, 0, 0]`.
2. Disconnect **both** `node1` and `node2` from `net_default`:
   ```bash
   docker network disconnect net_default node1
   docker network disconnect net_default node2
   ```
3. *(Optional)* Verify with `docker ps --filter "network=net_default"` that only `node0` remains attached to `net_default`.

#### 2. Step-by-Step Staggered Reconnection & Messaging
1. **Node 1 (`5001`) sends $M_1$ (while isolated):**
   * Type `"Hey everyone, planning a weekend trip!"` on **Node 1 (`5001`)**.
   * Node 1 updates its clock to `[1, 0, 0]`. Neither Node 2 nor Node 3 receives $M_1$.
2. **Reconnect Node 2 (`node1`) to `net_default`, and Node 1 sends $M_2$:**
   ```bash
   docker network connect net_default node1
   ```
   * On **Node 1 (`5001`)**, type `"Thinking of going to the mountains."` (stamps `VC: [2, 0, 0]`).
   * **Observe Node 2 (`5002`):** Node 2 receives $M_2$ (`[2, 0, 0]`), sees its own clock is `[0, 0, 0]`, and places $M_2$ into its **Hold-Back Queue** because `msg_vc[0] = 2 != local_vc[0] + 1` (it is missing $M_1$ with `[1, 0, 0]`).
3. **Reconnect Node 3 (`node2`) to `net_default`, and Node 2 sends a message $M_3$:**
   ```bash
   docker network connect net_default node2
   ```
   * Within 5 seconds (while $M_2$ is still waiting in Node 2's queue), send $M_3$: `"Good morning from Romania!"` from **Node 2 (`5002`)**.
   * Node 2 increments its own component (`VC: [0, 1, 0]`) and sends $M_3$ to **Node 1** and **Node 3**.
   * **Observe Node 1 (`5001`):** Node 1 (`[2, 0, 0]`) delivers $M_3$ (`[0, 1, 0]`) immediately (`VC: [2, 1, 0]`) because $M_3$ is independent of $M_1$ and $M_2$.
   * **Observe Node 3 (`5003`):** Node 3 (`[0, 0, 0]`) also delivers $M_3$ (`[0, 1, 0]`) immediately (`VC: [0, 1, 0]`), showing that independent messages from a reconnected node are not blocked by missing messages from Node 1.
4. **Trigger a Causally Dependent Message $M_4$ from Node 1 (`5001`):**
   * Now that Node 1's clock is `[2, 1, 0]`, send $M_4$: `"Morning! Want to join our trip?"` from **Node 1 (`5001`)** (`VC: [3, 1, 0]`).
   * **Observe Node 3 (`5003`):** Node 3 receives $M_4$ (`[3, 1, 0]`) while its local clock is `[0, 1, 0]`. Even though Node 3 has already seen Node 2's greeting (`local_vc[1] == 1`), it holds $M_4$ in its **Hold-Back Queue** because it is missing $M_1$ (`[1, 0, 0]`) and $M_2$ (`[2, 0, 0]`) from Node 1.
   * **Cascading Sync (~5 seconds later):** Once the 5-second wait expires on Node 2 and Node 3, their anti-entropy loops pull the missing messages ($M_1$ and $M_2$) from Node 1's `/history` and flush every node's Hold-Back Queue so all three regions converge to the exact same causal chat history.

#### Key Takeaways from Use Case 2
* **Per-Sender Sequence Tracking:** A node buffers any message where `msg_vc[sender] > local_vc[sender] + 1` (e.g., Node 2 holding `[2, 0, 0]` while missing `[1, 0, 0]`).
* **Independence of Concurrent Branches:** Reconnecting two nodes shows that causal waiting only blocks messages on a **dependent conversation thread**—independent messages from Node 2 (`[0, 1, 0]`) still appear immediately on Node 3 even while Node 1's messages (`[1, 0, 0] -> [2, 0, 0] -> [3, 1, 0]`) remain buffered in the **Hold-Back Queue** until anti-entropy syncs them.

---

## 3. Tasks & exercises

Once you understand how causal buffering and anti-entropy recovery work in the baseline cluster, implement the following **three extensions** in `app.py`, `templates/index.html`, and `docker-compose.yml`.

### Exercise 1: Dynamic Scaling to 4 Nodes
Verify and configure the cluster to support a 4th regional server.
* **Task:** Add a fourth service (`node3`, named `Node 4 (Brasil)`) on host port **`5004`** in `docker-compose.yml` and update all `PEERS` lists so every node includes the other three peers.
* **Requirement:** Ensure every node dynamically determines the cluster size from `PEERS` (`len(PEERS) + 1`) and displays/syncs a 4-element Vector Clock (`[0, 0, 0, 0]`).

### Exercise 2: Total Causal Ordering / Tie-Breaking
Vector clocks order causally related events, but **concurrent** messages (e.g., `[1, 0, 0, 0]` and `[0, 1, 0, 0]`) can still appear in different orders on different nodes depending on network arrival time.
* **Task:** Enforce **Total Causal Ordering** so every node renders concurrent messages in the exact same deterministic order.
* **Hint:** Sort `delivered_messages` using a deterministic key such as `(sum(msg["vc"]), msg["sender_id"])` while preserving causal precedence.

### Exercise 3: Runtime Chaos UI Control
* **Task:** Add a numeric input box and button to `templates/index.html` (and a corresponding backend route in `app.py`) allowing a user to change the outbound network delay (in seconds) **at runtime** without restarting the Docker containers.
* **Requirement:** Ensure updates to the delay value are thread-safe using `lock`.

---

## 4. Running Automated Verification Tests

While your cluster is running (`docker compose up --build`), open a **second terminal tab** in Codespaces and run the test suite:

```bash
pytest -v
```

### Troubleshooting
* **Containers won't start or changes aren't showing up:** Press `Ctrl+C` in the terminal and run `docker compose up --build --force-recreate`.
* **Stale messages between tests:** Click **Reset All Nodes** in any browser window or restart the containers.
