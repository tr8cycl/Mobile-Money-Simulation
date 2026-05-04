"""
server.py  —  Distributed Mobile Money Node  (Python v5.3)

Port of C v5.3 server.c + txn.c.  All 11 C modules are preserved:
  1.  Global State
  2.  Account Logic        register / auth / deposit / withdraw / transfer
  3.  Network Helpers      broadcast, reply helpers
  4.  Consensus (2PC)      finalize_commit, deliver_commit
  5.  Holdback Buffer      per-account out-of-order COMMIT buffering
  6.  Quorum Balance Read  handle_quorum_balance
  7.  Peer Sync            sync_from_peers
  8.  Worker Thread        worker_main
  9.  Request Demux        demux  (reception thread — pure routing)
  10. Delivery Thread      delivery_thread_main
  11. main                 WAL replay → peer sync → start threads

New in v5.3 (preserved from C):
  - WAL replay on boot rebuilds users[] before peer sync
  - Per-account seq_no enforces commit ordering; out-of-order commits are
    held in a holdback buffer until the gap fills
  - Duplicate-detection ring buffer (last 200 txn_ids)
  - Per-account serialisation queue (one active txn per account at a time)

USAGE:
    python server.py <node_index>        # 0, 1, or 2
"""

import socket
import json
import threading
import queue
import time
import random
import sys
import os
from datetime import datetime
from collections import deque

from protocol import *

# ═══════════════════════════════════════════════════════════════════════════
# MODULE 1 — GLOBAL STATE
# ═══════════════════════════════════════════════════════════════════════════

class DistributedServer:
    def __init__(self, node_idx: int):
        self.node_idx = node_idx
        self.config = next((n for n in CLUSTER_NODES if n["id"] == node_idx), None)
        if not self.config:
            raise ValueError(f"Node ID {node_idx} not in nodes.json")
        # ... rest of init mostly same, but MAX_NODES is now dynamic

        self.config      = CLUSTER_NODES[node_idx]
        self.cluster     = CLUSTER_NODES
        self.n_nodes     = len(self.cluster)
        self.quorum      = self.n_nodes // 2 + 1

        # Account table and vector clock
        # users[slot] = {id, pin, balance, active, vc, seq}
        self.users: list = [None] * MAX_USERS
        self.global_vc: list = zero_vc()
        self.version: int = 0

        # State lock — held by worker during commit, delivery thread during apply
        self.state_lock  = threading.Lock()

        # Socket (bound in run())
        self.sock = None

        # ── Transaction slot table (C: active_txns[MAX_CONCURRENT_TXN]) ──
        # txn_id → {votes, acked_nodes, event, pending, client_addr, started_at, account_slot}
        self.active_txns: dict = {}
        self.txns_lock   = threading.Lock()

        # ── Per-account serialisation queues (C: AccountQueue) ───────────
        # slot → deque of txn_ids waiting; a Condition guards each slot
        self.account_queues: list = [deque() for _ in range(MAX_USERS)]
        self.account_locks:  list = [threading.Condition() for _ in range(MAX_USERS)]

        # ── Holdback buffers (C: AccountHoldback) ────────────────────────
        # slot → list of (seq_no, packet) parked because seq_no > local_seq+1
        self.holdbacks:      list = [[] for _ in range(MAX_USERS)]
        self.holdback_locks: list = [threading.Lock() for _ in range(MAX_USERS)]

        # ── Work queue (C: WorkQueue) ─────────────────────────────────────
        self.work_queue = queue.Queue(maxsize=MAX_CONCURRENT_TXN)

        # ── Delivery queue — reception → delivery thread ──────────────────
        self.delivery_queue       = queue.Queue(maxsize=256)

        # ── Duplicate-detection ring (C: DuplicateBuffer, size 200) ───────
        self.dup_ring   = deque(maxlen=200)
        self.dup_lock   = threading.Lock()

        # ── Atomic txn sequence counter ───────────────────────────────────
        self._txn_seq      = 0
        self._txn_seq_lock = threading.Lock()

        # ── WAL log file handle ───────────────────────────────────────────
        self.log_path = f"node{node_idx}.log"
        self.log_file = None
        self.log_lock = threading.Lock()

    # ═══════════════════════════════════════════════════════════════════════
    # MODULE 2 — ACCOUNT LOGIC
    # ═══════════════════════════════════════════════════════════════════════

    def _slot(self, client_id: int) -> int:
        return client_id % MAX_USERS

    def _auth(self, client_id: int, pin: int) -> bool:
        u = self.users[self._slot(client_id)]
        return u is not None and u["active"] and u["pin"] == pin

    def _slot_free(self, candidate_id: int) -> bool:
        u = self.users[self._slot(candidate_id)]
        return u is None or not u["active"]

    def _account_register(self, client_id: int, pin: int, vc: list):
        slot = self._slot(client_id)
        self.users[slot] = {
            "id":      client_id,
            "pin":     pin,
            "balance": 0,
            "active":  True,
            "vc":      list(vc),
            "seq":     0,
        }
        print(f"[ACCOUNT] Registered {client_id}")

    def _account_apply(self, client_id: int, action: int,
                        amount: int, incoming_vc: list) -> bool:
        """Deposit or withdraw. Returns False on insufficient funds."""
        slot = self._slot(client_id)
        u    = self.users[slot]
        if action == ACTION_WITHDRAW:
            if u["balance"] < amount:
                return False
            u["balance"] -= amount
        else:
            u["balance"] += amount
        u["seq"] += 1
        vc_merge(u["vc"], incoming_vc)
        vc_tick(u["vc"], self.node_idx)
        print(f"[ACCOUNT] {'Deposit' if action == ACTION_DEPOSIT else 'Withdraw'} "
              f"{client_id}: balance={u['balance']} seq={u['seq']}")
        return True

    def _account_transfer(self, sender_id: int, recipient_id: int,
                           amount: int, incoming_vc: list) -> int:
        """Returns 1 success, 0 insufficient, -1 recipient not found."""
        si = self._slot(sender_id)
        ri = self._slot(recipient_id)
        ru = self.users[ri]
        if ru is None or not ru["active"]:
            return -1
        su = self.users[si]
        if su["balance"] < amount:
            return 0
        su["balance"] -= amount;  su["seq"] += 1
        ru["balance"] += amount;  ru["seq"] += 1
        vc_merge(su["vc"], incoming_vc); vc_tick(su["vc"], self.node_idx)
        vc_merge(ru["vc"], incoming_vc); vc_tick(ru["vc"], self.node_idx)
        print(f"[ACCOUNT] Transfer {sender_id}->{recipient_id}: "
              f"amt={amount} s_bal={su['balance']} r_bal={ru['balance']}")
        return 1

    def _account_commit(self, p: dict):
        """Apply a committed packet to local account state (state_lock held)."""
        if p["orig_action"] == ACTION_REGISTER:
            self._account_register(p["clientID"], p["pin"], p["vc"])
        elif p["orig_action"] == ACTION_TRANSFER:
            self._account_transfer(p["clientID"], p["recipientID"], p["amount"], p["vc"])
        else:
            self._account_apply(p["clientID"], p["orig_action"], p["amount"], p["vc"])

    # ═══════════════════════════════════════════════════════════════════════
    # MODULE 3 — NETWORK HELPERS
    # ═══════════════════════════════════════════════════════════════════════

    def _send_to_node(self, idx: int, p: dict):
        node = self.cluster[idx]
        try:
            self.sock.sendto(packet_encode(p), (node["ip"], node["port"]))
        except Exception as e:
            print(f"[NET] Failed to send to node {idx}: {e}")

    def _broadcast(self, p: dict):
        for i in range(self.n_nodes):
            if i != self.node_idx:
                self._send_to_node(i, p)

    def _reply(self, addr: tuple, p: dict):
        try:
            self.sock.sendto(packet_encode(p), addr)
        except Exception as e:
            print(f"[NET] Reply failed: {e}")

    def _reply_ok(self, addr: tuple, client_id: int, balance: int, msg: str):
        self._reply(addr, make_packet(
            action=ACTION_RESULT, nodeID=self.node_idx,
            clientID=client_id, balance=balance, msg=msg))

    def _reply_error(self, addr: tuple, msg: str):
        self._reply(addr, make_packet(
            action=ACTION_RESULT, nodeID=self.node_idx, msg=msg))

    # ═══════════════════════════════════════════════════════════════════════
    # MODULE 4 — CONSENSUS (2PC)
    # ═══════════════════════════════════════════════════════════════════════

    def _finalize_commit(self, txn: dict):
        """
        Phase-2 leader path.
        Stamps seq_no, applies locally, broadcasts COMMIT, replies to client.
        state_lock is NOT held on entry — acquired inside.
        """
        p = txn["pending"]

        with self.state_lock:
            vc_tick(self.global_vc, self.node_idx)
            p["vc"] = list(self.global_vc)

            slot    = self._slot(p["clientID"])
            u       = self.users[slot]
            new_seq = (u["seq"] + 1) if u else 1
            p["seq_no"] = new_seq

            self._account_commit(p)
            self.version += 1

        # Broadcast COMMIT — real action is stashed in orig_action field
        commit = dict(p)
        commit["action"]     = ACTION_COMMIT
        commit["nodeID"]     = self.node_idx
        # orig_action already set correctly in p from worker_main
        self._broadcast(commit)

        # Build reply
        with self.state_lock:
            u = self.users[self._slot(p["clientID"])]
            bal = u["balance"] if u else 0

        action = p["orig_action"]
        if action == ACTION_REGISTER:
            msg = f"Account created. Your ID is {p['clientID']}."
        elif action == ACTION_DEPOSIT:
            msg = f"Deposit successful. New balance: {bal}."
        elif action == ACTION_WITHDRAW:
            msg = f"Withdrawal successful. New balance: {bal}."
        elif action == ACTION_TRANSFER:
            msg = (f"Transfer of {p['amount']} to account "
                   f"{p['recipientID']} successful. Balance: {bal}.")
        else:
            msg = "OK"

        self._reply_ok(txn["client_addr"], p["clientID"], bal, msg)
        self._log_write("LEADER", p, bal)
        print(f"[LEADER] Committed txn={p['txn_id']} seq={p['seq_no']} version={self.version}")

    def _deliver_commit(self, p: dict, sender: int):
        """
        Follower commit delivery.
        Enforces seq_no ordering: if seq_no != local_seq+1, park in holdback.
        """
        slot = self._slot(p["clientID"])

        with self.state_lock:
            u        = self.users[slot]
            local_seq = u["seq"] if u else 0

        seq_no = p.get("seq_no", 0)

        if seq_no <= local_seq:
            # Duplicate — already applied
            print(f"[DELIVER] Drop duplicate seq={seq_no} account={p['clientID']}")
            return

        if seq_no != local_seq + 1:
            # Out of order — park in holdback
            print(f"[HOLDBACK] Park seq={seq_no} (local_seq={local_seq}) "
                  f"account={p['clientID']}")
            self._holdback_insert(slot, p, sender)
            return

        # In order — apply
        self._deliver_one(p, sender)
        # Flush any buffered entries that are now in sequence
        self._holdback_flush(slot)

    def _deliver_one(self, p: dict, sender: int):
        """Apply a single in-order committed packet on a follower (state_lock acquired inside)."""
        with self.state_lock:
            vc_tick(self.global_vc, sender)
            vc_merge(self.global_vc, p["vc"])
            self._account_commit(p)
            self.version += 1
            slot = self._slot(p["clientID"])
            u    = self.users[slot]
            bal  = u["balance"] if u else 0

        self._log_write("FOLLOWER", p, bal)
        print(f"[DELIVER] node={sender} seq={p.get('seq_no')} version={self.version}")

    # ═══════════════════════════════════════════════════════════════════════
    # MODULE 5 — HOLDBACK BUFFER
    # ═══════════════════════════════════════════════════════════════════════

    def _holdback_insert(self, slot: int, p: dict, sender: int):
        with self.holdback_locks[slot]:
            if len(self.holdbacks[slot]) < QUEUE_DEPTH:
                self.holdbacks[slot].append((p.get("seq_no", 0), p, sender))
                self.holdbacks[slot].sort(key=lambda x: x[0])

    def _holdback_flush(self, slot: int):
        """After an in-order delivery, drain any consecutive buffered entries."""
        while True:
            # Read local_seq outside the holdback lock to avoid
            # nested lock ordering (holdback_lock → state_lock).
            with self.state_lock:
                u         = self.users[slot]
                local_seq = u["seq"] if u else 0

            with self.holdback_locks[slot]:
                if not self.holdbacks[slot]:
                    break
                next_seq, p, sender = self.holdbacks[slot][0]
                if next_seq <= local_seq:
                    # Duplicate — discard
                    self.holdbacks[slot].pop(0)
                    continue
                if next_seq != local_seq + 1:
                    break
                self.holdbacks[slot].pop(0)

            self._deliver_one(p, sender)

    # ═══════════════════════════════════════════════════════════════════════
    # MODULE 6 — QUORUM BALANCE READ
    # ═══════════════════════════════════════════════════════════════════════

    def _handle_quorum_balance(self, p: dict, client_addr: tuple):
        """
        Broadcast BAL_REQ to all peers, collect responses, return the balance
        with the highest (most recent) vector clock.  Requires quorum-1 ACKs.
        """
        slot = self._slot(p["clientID"])
        req  = make_packet(action=ACTION_BAL_REQ, nodeID=self.node_idx,
                           clientID=p["clientID"])

        with self.state_lock:
            u = self.users[slot]
            if u is None or not u["active"]:
                self._reply_error(client_addr, "Account not found.")
                return
            best_balance = u["balance"]
            best_vc      = list(u["vc"])

        quorum_needed = self.n_nodes // 2
        acks = 0

        # Use a dedicated helper socket so we don't interfere with the main
        # recv loop.  The earlier _broadcast(req) is removed — we send via
        # this helper so the replies come back to the same socket we read from.
        helper = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        helper.settimeout(0.5)
        try:
            helper.bind(("0.0.0.0", 0))
            req2 = make_packet(action=ACTION_BAL_REQ, nodeID=self.node_idx,
                               clientID=p["clientID"])
            for i, node in enumerate(self.cluster):
                if i != self.node_idx:
                    helper.sendto(packet_encode(req2), (node["ip"], node["port"]))

            for _ in range(self.n_nodes - 1):
                try:
                    data, _ = helper.recvfrom(4096)
                    ba = packet_decode(data)
                    if ba.get("action") != ACTION_BAL_ACK:
                        continue
                    if ba.get("clientID") != p["clientID"]:
                        continue
                    acks += 1
                    if vc_hb(best_vc, ba.get("vc", zero_vc())):
                        best_balance = ba["balance"]
                        best_vc      = ba["vc"]
                except socket.timeout:
                    break
                except ConnectionResetError:
                    # Windows WinError 10054 — peer not reachable, count as no ack
                    continue
                except OSError:
                    continue
        finally:
            helper.close()

        if acks < quorum_needed:
            self._reply_error(client_addr, "Network issue. Please try again in a moment.")
            return

        self._reply_ok(client_addr, p["clientID"], best_balance,
                       f"Your current balance is {best_balance}.")

    # ═══════════════════════════════════════════════════════════════════════
    # MODULE 7 — PEER SYNC
    # ═══════════════════════════════════════════════════════════════════════

    def _sync_from_peers(self):
        """
        On boot: broadcast SYNC_REQ, collect SYNC_ACK responses.
        Adopt the highest-version state seen (including our own WAL state).
        """
        if self.n_nodes <= 1:
            return

        needed = self.n_nodes // 2
        req    = make_packet(action=ACTION_SYNC_REQ, nodeID=self.node_idx)

        # Use a fresh socket with short timeout so we don't block the main loop
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.settimeout(2.0)
        try:
            s.bind(("0.0.0.0", 0))
            for i, node in enumerate(self.cluster):
                if i != self.node_idx:
                    s.sendto(packet_encode(req), (node["ip"], node["port"]))

            best_version = self.version
            best_users   = None
            best_vc      = None
            responded    = 0

            for _ in range(self.n_nodes - 1):
                try:
                    data, _ = s.recvfrom(65535)
                    sp = packet_decode(data)
                    if sp.get("action") != ACTION_SYNC_ACK:
                        continue
                    responded += 1
                    print(f"[SYNC] Node {sp.get('nodeID')}: version={sp.get('version')}")
                    if sp.get("version", 0) > best_version:
                        best_version = sp["version"]
                        best_users   = sp["users"]
                        best_vc      = sp["global_vc"]
                except socket.timeout:
                    break
                except ConnectionResetError:
                    # Windows (WinError 10054): ICMP port-unreachable from a
                    # peer that is not running yet — not fatal, keep trying.
                    continue
                except OSError:
                    continue
        finally:
            s.close()

        if responded < needed:
            print(f"[BOOT] Only {responded}/{needed} peers online.")
        else:
            print(f"[BOOT] Quorum met ({responded}/{needed}).")

        if best_users is not None:
            with self.state_lock:
                # Rebuild users list from sync data
                self.users = [None] * MAX_USERS
                for entry in best_users:
                    if entry and entry.get("active"):
                        slot = entry["id"] % MAX_USERS
                        self.users[slot] = entry
                self.global_vc = best_vc
                self.version   = best_version
            print(f"[SYNC] Adopted state v{best_version}.")
        else:
            print(f"[SYNC] Local WAL state v{self.version} is current.")

    # ═══════════════════════════════════════════════════════════════════════
    # MODULE 8 — WORKER THREAD
    # ═══════════════════════════════════════════════════════════════════════

    def _worker_main(self):
        while True:
            try:
                p, client_addr = self.work_queue.get(timeout=1.0)
            except queue.Empty:
                continue

            # Balance: quorum read — no 2PC needed
            if p["action"] == ACTION_BALANCE:
                if not self._auth(p["clientID"], p["pin"]):
                    self._reply_error(client_addr, "Authentication failed. Please check your PIN.")
                else:
                    self._handle_quorum_balance(p, client_addr)
                self.work_queue.task_done()
                continue

            # ── Validate ────────────────────────────────────────────────
            if p["action"] == ACTION_REGISTER:
                new_id = None
                with self.state_lock:
                    for _ in range(1000):
                        cid = random.randint(10000, 99999)
                        if self._slot_free(cid):
                            new_id = cid
                            break
                if new_id is None:
                    self._reply_error(client_addr,
                                      "Service unavailable. Please try again later.")
                    self.work_queue.task_done()
                    continue
                p["clientID"] = new_id
                p["vc"]       = zero_vc()
            else:
                if not self._auth(p["clientID"], p["pin"]):
                    self._reply_error(client_addr,
                                      "Authentication failed. Please check your PIN.")
                    self.work_queue.task_done()
                    continue

            slot = self._slot(p["clientID"])

            if p["action"] == ACTION_WITHDRAW:
                with self.state_lock:
                    u = self.users[slot]
                    if u and u["balance"] < p["amount"]:
                        self._reply_error(client_addr,
                            f"Withdrawal failed. Insufficient funds. Balance: {u['balance']}.")
                        self.work_queue.task_done()
                        continue

            if p["action"] == ACTION_TRANSFER:
                if p["recipientID"] == p["clientID"]:
                    self._reply_error(client_addr,
                                      "Transfer failed. You cannot transfer to your own account.")
                    self.work_queue.task_done()
                    continue
                if p["amount"] <= 0:
                    self._reply_error(client_addr, "Amount must be greater than zero.")
                    self.work_queue.task_done()
                    continue
                with self.state_lock:
                    ru = self.users[self._slot(p["recipientID"])]
                    su = self.users[slot]
                    if ru is None or not ru["active"]:
                        self._reply_error(client_addr,
                                          "Transfer failed. Recipient account not found.")
                        self.work_queue.task_done()
                        continue
                    if su["balance"] < p["amount"]:
                        self._reply_error(client_addr,
                            f"Transfer failed. Insufficient funds. Balance: {su['balance']}.")
                        self.work_queue.task_done()
                        continue

            # ── Allocate transaction slot ────────────────────────────────
            txn_id = self._txn_next_id()
            p["txn_id"]     = txn_id
            p["orig_action"] = p["action"]   # stash real action before 2PC

            event = threading.Event()
            txn   = {
                "txn_id":      txn_id,
                "pending":     p,
                "client_addr": client_addr,
                "votes":       1,            # self-vote
                "acked":       set([self.node_idx]),
                "event":       event,
                "started_at":  time.time(),
                "account_slot": slot,
            }
            with self.txns_lock:
                self.active_txns[txn_id] = txn

            # ── Join per-account serialisation queue ─────────────────────
            self._queue_join(slot, txn_id)

            # Fast-path: single node
            if self.n_nodes == 1:
                self._finalize_commit(txn)
                self._queue_release(slot, txn_id)
                with self.txns_lock:
                    self.active_txns.pop(txn_id, None)
                self.work_queue.task_done()
                continue

            # ── Broadcast LOCK_REQ ───────────────────────────────────────
            lock_req = dict(p)
            lock_req["action"] = ACTION_LOCK_REQ
            lock_req["nodeID"] = self.node_idx
            self._broadcast(lock_req)

            # ── Wait for quorum ──────────────────────────────────────────
            quorum_reached = event.wait(timeout=TXN_TIMEOUT_S)

            with self.txns_lock:
                votes = txn["votes"]

            if not quorum_reached or votes < self.quorum:
                self._reply_error(client_addr,
                                  "Network issue. Please try again in a moment.")
            else:
                self._finalize_commit(txn)

            self._queue_release(slot, txn_id)
            with self.txns_lock:
                self.active_txns.pop(txn_id, None)
            self.work_queue.task_done()

    # ═══════════════════════════════════════════════════════════════════════
    # MODULE 9 — REQUEST DEMUX  (reception thread — pure routing)
    # ═══════════════════════════════════════════════════════════════════════

    def _demux(self, p: dict, src: tuple):
        action = p.get("action")

        if action == ACTION_PING:
            self._reply(src, make_packet(action=ACTION_PONG, nodeID=self.node_idx))
            return

        if action == ACTION_SYNC_REQ:
            with self.state_lock:
                users_list = [u for u in self.users if u is not None]
                gvc        = list(self.global_vc)
                ver        = self.version
            self._reply(src, {
                "action":    ACTION_SYNC_ACK,
                "version":   ver,
                "nodeID":    self.node_idx,
                "users":     users_list,
                "global_vc": gvc,
            })
            return

        if action == ACTION_BAL_REQ:
            slot = self._slot(p["clientID"])
            with self.state_lock:
                u = self.users[slot]
                bal = u["balance"] if u else 0
                vc  = list(u["vc"]) if u else zero_vc()
            self._reply(src, make_packet(
                action=ACTION_BAL_ACK, nodeID=self.node_idx,
                clientID=p["clientID"], balance=bal, vc=vc))
            return

        if action == ACTION_LOCK_REQ:
            tid = p.get("txn_id")
            if self._duplicate_seen(tid):
                p["action"] = ACTION_LOCK_ACK
                self._reply(src, p)
                return
            p["action"] = ACTION_LOCK_ACK
            p["nodeID"] = self.node_idx
            self._reply(src, p)
            return

        if action == ACTION_LOCK_ACK:
            self._txn_ack(p.get("txn_id"), p.get("nodeID", 0))
            return

        if action == ACTION_COMMIT:
            # Route to delivery thread — never block the reception thread
            try:
                self.delivery_queue.put_nowait((dict(p), p.get("nodeID", 0)))
            except queue.Full:
                print("[DEMUX] Delivery queue full — dropping COMMIT")
            return

        # Silently discard RESULT packets (our own replies bouncing back in
        # loopback tests, or stray replies from other nodes to clients)
        if action == ACTION_RESULT:
            return

        # New client transaction
        action_name = ACTION_NAMES.get(action, str(action))
        print(f"[Node {self.node_idx}] Received {action_name} from {src} "
              f"clientID={p.get('clientID')} amount={p.get('amount', 0)}")
        try:
            self.work_queue.put_nowait((p, src))
        except queue.Full:
            self._reply_error(src, "Service at capacity. Please try again in a moment.")

    # ═══════════════════════════════════════════════════════════════════════
    # MODULE 10 — DELIVERY THREAD
    # ═══════════════════════════════════════════════════════════════════════

    def _delivery_thread_main(self):
        while True:
            try:
                p, sender = self.delivery_queue.get(timeout=1.0)
            except queue.Empty:
                continue
            self._deliver_commit(p, sender)
            self.delivery_queue.task_done()

    # ═══════════════════════════════════════════════════════════════════════
    # MODULE 11 — MAIN
    # Boot: bind socket → WAL replay → peer sync → start threads → recv loop
    # ═══════════════════════════════════════════════════════════════════════

    def run(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("0.0.0.0", self.config["port"]))
        print(f"[BOOT] Node {self.node_idx}  cluster={self.n_nodes}  quorum={self.quorum}")

        # Step 1 — WAL replay
        print(f"[BOOT] Replaying WAL: {self.log_path}")
        self.version = self._wal_replay()
        print(f"[BOOT] WAL replay complete: version={self.version}")

        # Open log for append
        self.log_file = open(self.log_path, "a")
        ts = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
        self.log_file.write(f"# WAL_VERSION={WAL_VERSION} "
                            f"node={self.node_idx} started={ts}\n")
        self.log_file.flush()

        # Step 2 — peer sync
        print("[BOOT] Syncing with peers...")
        self._sync_from_peers()

        # Step 3 — start worker + delivery threads
        for _ in range(WORKER_THREADS):
            t = threading.Thread(target=self._worker_main, daemon=True)
            t.start()
        threading.Thread(target=self._delivery_thread_main, daemon=True).start()

        print(f"[BOOT] Node {self.node_idx} ONLINE  "
              f"port={self.config['port']}  log={self.log_path}  version={self.version}")

        # Step 4 — reception loop (main thread only — pure routing)
        while True:
            try:
                data, src = self.sock.recvfrom(65535)
                p = packet_decode(data)
                self._demux(p, src)
            except ConnectionResetError:
                # Windows: ICMP port-unreachable when a peer is down.
                # Not fatal — just means the remote port was closed.
                continue
            except Exception as e:
                print(f"[RECV] Error: {e}")

    # ═══════════════════════════════════════════════════════════════════════
    # CONCURRENCY HELPERS  (Python equivalents of txn.c)
    # ═══════════════════════════════════════════════════════════════════════

    def _txn_next_id(self) -> int:
        with self._txn_seq_lock:
            self._txn_seq = (self._txn_seq + 1) & 0xFFFF
            return (self.node_idx << 16) | self._txn_seq

    def _txn_ack(self, txn_id: int, node_idx: int):
        with self.txns_lock:
            txn = self.active_txns.get(txn_id)
            if txn is None:
                return
            if node_idx not in txn["acked"]:
                txn["acked"].add(node_idx)
                txn["votes"] += 1
            if txn["votes"] >= self.quorum:
                txn["event"].set()

    def _queue_join(self, slot: int, txn_id: int):
        """Block until txn_id is at the head of the account's serialisation queue."""
        cond = self.account_locks[slot]
        q    = self.account_queues[slot]
        with cond:
            q.append(txn_id)
            cond.wait_for(lambda: q[0] == txn_id)

    def _queue_release(self, slot: int, txn_id: int):
        cond = self.account_locks[slot]
        q    = self.account_queues[slot]
        with cond:
            if q and q[0] == txn_id:
                q.popleft()
            cond.notify_all()

    def _duplicate_seen(self, txn_id: int) -> bool:
        with self.dup_lock:
            if txn_id in self.dup_ring:
                return True
            self.dup_ring.append(txn_id)
            return False

    # ═══════════════════════════════════════════════════════════════════════
    # WAL — Write-Ahead Log
    # ═══════════════════════════════════════════════════════════════════════

    def _log_write(self, role: str, p: dict, balance_after: int):
        """Thread-safe WAL write. Matches C log_write() format exactly."""
        if self.log_file is None:
            return
        ts     = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
        action = p.get("orig_action", p.get("action", 0))
        aname  = ACTION_NAMES.get(action, "UNKNOWN")
        slot   = self._slot(p["clientID"])
        u      = self.users[slot]
        seq    = u["seq"] if u else 0

        with self.log_lock:
            if action == ACTION_TRANSFER:
                ri    = self._slot(p["recipientID"])
                ru    = self.users[ri]
                rbal  = ru["balance"] if ru else 0
                rseq  = ru["seq"]     if ru else 0
                line  = (f"{ts} node={self.node_idx} role={role} action=TRANSFER "
                         f"account={p['clientID']} seq={seq} "
                         f"recipient={p['recipientID']} rseq={rseq} "
                         f"amount={p['amount']} balance_after={balance_after} "
                         f"recipient_balance_after={rbal} outcome=OK\n")
            elif action == ACTION_REGISTER:
                # Store PIN in amount field for WAL recovery (matches C)
                line  = (f"{ts} node={self.node_idx} role={role} action=REGISTER "
                         f"account={p['clientID']} seq=1 "
                         f"amount={p['pin']} balance_after=0 outcome=OK\n")
            else:
                line  = (f"{ts} node={self.node_idx} role={role} action={aname} "
                         f"account={p['clientID']} seq={seq} "
                         f"amount={p['amount']} balance_after={balance_after} outcome=OK\n")
            self.log_file.write(line)
            self.log_file.flush()

    def _wal_replay(self) -> int:
        """
        Read node<N>.log and rebuild self.users[].
        Returns the highest version (committed txn count) found.
        Only OUTCOME=OK lines are applied. Seq deduplication prevents
        double-application of LEADER+FOLLOWER pairs.
        """
        if not os.path.exists(self.log_path):
            print(f"[WAL] No log file at {self.log_path} — cold start.")
            return 0

        version     = 0
        replayed    = 0
        header_found = False
        version_ok   = False

        with open(self.log_path, "r") as f:
            lines = f.readlines()

        for line in lines:
            line = line.strip()
            if not line:
                continue
            if line.startswith("#"):
                if "WAL_VERSION=" in line:
                    header_found = True
                    if f"WAL_VERSION={WAL_VERSION}" in line:
                        version_ok = True
                continue

        if header_found and not version_ok:
            print("[WAL] Log version mismatch — cold start.")
            return 0
        if not header_found:
            print("[WAL] No WAL header found — fresh log, cold start.")
            return 0

        for line in lines:
            line = line.strip()
            if not line or line.startswith("#"):
                continue

            kv = {}
            for tok in line.split():
                if "=" in tok:
                    k, _, v = tok.partition("=")
                    kv[k] = v

            if kv.get("outcome") != "OK":
                continue

            aname  = kv.get("action", "")
            action_map = {"REGISTER": ACTION_REGISTER, "DEPOSIT": ACTION_DEPOSIT,
                          "WITHDRAW": ACTION_WITHDRAW, "TRANSFER": ACTION_TRANSFER}
            action = action_map.get(aname, 0)
            if action == 0:
                continue

            try:
                account  = int(kv["account"])
                seq      = int(kv["seq"])
                amount   = int(kv.get("amount", 0))
                bal_after = int(kv.get("balance_after", 0))
            except (KeyError, ValueError):
                continue

            slot = account % MAX_USERS

            if action == ACTION_REGISTER:
                if self.users[slot] and self.users[slot]["active"]:
                    version += 1; replayed += 1; continue
                self.users[slot] = {
                    "id": account, "active": True, "balance": 0,
                    "pin": amount,  # PIN stored in amount field
                    "seq": 0, "vc": zero_vc(),  # seq=0 so first deposit (seq=1) is not skipped as duplicate
                }

            elif action in (ACTION_DEPOSIT, ACTION_WITHDRAW):
                u = self.users[slot]
                if u is None or not u["active"]:
                    continue
                if seq <= u["seq"]:   # duplicate
                    version += 1; replayed += 1; continue
                u["balance"] = bal_after
                u["seq"]     = seq

            elif action == ACTION_TRANSFER:
                try:
                    recipient = int(kv["recipient"])
                    rseq      = int(kv["rseq"])
                    rbal      = int(kv["recipient_balance_after"])
                except (KeyError, ValueError):
                    continue
                u = self.users[slot]
                if u is None or not u["active"]:
                    continue
                if seq <= u["seq"]:
                    version += 1; replayed += 1; continue
                rslot = recipient % MAX_USERS
                u["balance"] = bal_after
                u["seq"]     = seq
                if self.users[rslot] is None:
                    self.users[rslot] = {
                        "id": recipient, "active": True, "balance": 0,
                        "pin": 0, "seq": 0, "vc": zero_vc(),
                    }
                self.users[rslot]["balance"] = rbal
                self.users[rslot]["seq"]     = rseq

            version  += 1
            replayed += 1

        print(f"[WAL] Replayed {replayed} entries from {self.log_path} — version={version}")
        return version


# ── Entry point ───────────────────────────────────────────────────────────

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python server.py <node_index>  (0, 1, or 2)")
        sys.exit(1)
    idx = int(sys.argv[1])
    if idx < 0 or idx >= len(CLUSTER_NODES):
        print(f"Node index {idx} out of range (0–{len(CLUSTER_NODES)-1})")
        sys.exit(1)
    DistributedServer(idx).run()
