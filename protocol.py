"""
protocol.py — v6.0 Wire protocol with dynamic nodes for LAN scalability.
"""
import json
import os

# ── Dynamic cluster (scalable on LAN) ─────────────────────────────────────
if os.path.exists("nodes.json"):
    with open("nodes.json") as f:
        CLUSTER_NODES = json.load(f)
    print(f"[PROTO] Loaded {len(CLUSTER_NODES)} nodes from nodes.json")
"""else:
    CLUSTER_NODES = [
        {"id": 0, "ip": "127.0.0.1", "port": 9001},
        {"id": 1, "ip": "127.0.0.1", "port": 9002},
        {"id": 2, "ip": "127.0.0.1", "port": 9003},
    ]
    print("[PROTO] Using default 3-node cluster. Create nodes.json for more/LAN.")
"""
MAX_NODES = len(CLUSTER_NODES)

# ── Limits ────────────────────────────────────────────────────────────────
MAX_USERS          = 100
MAX_CONCURRENT_TXN = 100
WORKER_THREADS     = 4
QUEUE_DEPTH        = 50
TXN_TIMEOUT_S      = 5.0
WAL_VERSION        = 1

# ── Client-facing action codes ────────────────────────────────────────────
ACTION_REGISTER = 1
ACTION_DEPOSIT  = 2
ACTION_WITHDRAW = 3
ACTION_BALANCE  = 4
ACTION_TRANSFER = 5

# ── Internal cluster protocol codes ──────────────────────────────────────
ACTION_LOCK_REQ = 100
ACTION_LOCK_ACK = 101
ACTION_COMMIT   = 102
ACTION_SYNC_REQ = 103
ACTION_SYNC_ACK = 104
ACTION_BAL_REQ  = 105
ACTION_BAL_ACK  = 106
ACTION_PING     = 107
ACTION_PONG     = 108
ACTION_RESULT   = 200

ACTION_NAMES = {
    ACTION_REGISTER: "REGISTER",
    ACTION_DEPOSIT:  "DEPOSIT",
    ACTION_WITHDRAW: "WITHDRAW",
    ACTION_BALANCE:  "BALANCE",
    ACTION_TRANSFER: "TRANSFER",
}

# ── Vector-clock helpers (dynamic MAX_NODES safe) ────────────────────────
def zero_vc():
    return [0] * MAX_NODES

def vc_merge(dst: list, src: list):
    for i in range(min(len(dst), len(src))):
        if src[i] > dst[i]:
            dst[i] = src[i]

def vc_tick(vc: list, me: int):
    if me < len(vc):
        vc[me] += 1

def vc_gte(a: list, b: list) -> bool:
    m = min(len(a), len(b))
    return all(a[i] >= b[i] for i in range(m))

def vc_hb(a: list, b: list) -> bool:
    """True if a happened-before b."""
    less = False
    m = min(len(a), len(b))
    for i in range(m):
        if a[i] > b[i]:
            return False
        if a[i] < b[i]:
            less = True
    return less

def vc_concurrent(a: list, b: list) -> bool:
    return not vc_gte(a, b) and not vc_gte(b, a)

def vc_causal_ready(msg_vc: list, local_vc: list, sender: int) -> bool:
    if sender >= len(msg_vc) or sender >= len(local_vc):
        return False
    if msg_vc[sender] != local_vc[sender] + 1:
        return False
    return all(msg_vc[k] <= local_vc[k] for k in range(min(len(msg_vc), len(local_vc))) if k != sender)

# ── Packet encode / decode ────────────────────────────────────────────────
def packet_encode(p: dict) -> bytes:
    return json.dumps(p).encode()

def packet_decode(data: bytes) -> dict:
    return json.loads(data.decode())

def make_packet(**kwargs) -> dict:
    base = {
        "action":      0,
        "clientID":    0,
        "amount":      0,
        "pin":         0,
        "balance":     0,
        "nodeID":      0,
        "msg":         "",
        "vc":          zero_vc(),
        "recipientID": 0,
        "txn_id":      0,
        "seq_no":      0,
        "orig_action": 0,
    }
    base.update(kwargs)
    return base