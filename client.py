"""
client.py — v6.0 Distributed Mobile Money Client
"""
import socket
import random
import os
import sys
import time

from protocol import *

def _next_txn_id(_seq=[0]) -> int:
    _seq[0] = (_seq[0] + 1) & 0xFFFF
    return ((os.getpid() & 0xFF) << 16) | _seq[0]

def _input_int(prompt: str) -> int:
    while True:
        try:
            return int(input(prompt))
        except ValueError:
            print("  Please enter a number.")

def run_client():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(4.0)

    while True:
        print("\n" + "=" * 48)
        print("      DISTRIBUTED MOBILE MONEY  (v6.0)")
        print("=" * 48)
        print("  [1]  Register a New Account")
        print("  [2]  Deposit Money")
        print("  [3]  Withdraw Money")
        print("  [4]  Check Account Balance")
        print("  [5]  Send Money / Transfer to Another Account")
        print("  [6]  Exit")
        print("=" * 48)

        try:
            choice = _input_int("  Select an option: ")
        except (EOFError, KeyboardInterrupt):
            break

        if choice == 6:
            print("\n  Thank you for using Distributed Mobile Money. Goodbye.")
            break
        if choice not in (1, 2, 3, 4, 5):
            print("  Invalid option. Please choose a number between 1 and 6.")
            continue

        p = make_packet(action=choice, txn_id=_next_txn_id())

        # ── Gather inputs per action ─────────────────────────────────────
        if choice == 1:
            # Register — no account ID needed yet, but ask for a PIN to set
            print("\n  --- Register a New Account ---")
            p["pin"] = _input_int("  Choose a 4-digit PIN: ")

        elif choice == 2:
            print("\n  --- Deposit Money ---")
            p["clientID"] = _input_int("  Account ID: ")
            p["pin"]      = _input_int("  Enter PIN: ")
            p["amount"]   = _input_int("  Amount to deposit: ")

        elif choice == 3:
            print("\n  --- Withdraw Money ---")
            p["clientID"] = _input_int("  Account ID: ")
            p["pin"]      = _input_int("  Enter PIN: ")
            p["amount"]   = _input_int("  Amount to withdraw: ")

        elif choice == 4:
            print("\n  --- Check Account Balance ---")
            p["clientID"] = _input_int("  Account ID: ")
            p["pin"]      = _input_int("  Enter PIN: ")

        elif choice == 5:
            print("\n  --- Send Money / Transfer ---")
            p["clientID"]    = _input_int("  Your Account ID: ")
            p["pin"]         = _input_int("  Enter PIN: ")
            p["recipientID"] = _input_int("  Recipient's Account ID: ")
            p["amount"]      = _input_int("  Amount to send: ")

        # Improved retry + failover
        nodes = list(CLUSTER_NODES)
        random.shuffle(nodes)
        replied = False

        for attempt in range(2):  # extra retry round
            for node in nodes:
                try:
                    addr = (node["ip"], node["port"])
                    sock.sendto(packet_encode(p), addr)
                    data, _ = sock.recvfrom(65535)
                    r = packet_decode(data)
                    msg = r.get('msg', '(no message)')
                    print(f"\n  {msg}")
                    if choice == 1 and r.get("clientID", 0) > 0:
                        print(f"  Your Account ID : {r['clientID']}")
                        print(f"  Keep this ID and your PIN safe.")
                    # Only show balance on genuine success responses
                    is_error = any(word in msg.lower() for word in (
                        "failed", "insufficient", "not found",
                        "authentication", "unavailable", "issue", "cannot",
                        "must be", "capacity",
                    ))
                    if choice in (2, 3, 4, 5) and "balance" in r and not is_error:
                        print(f"  Account Balance : {r['balance']}")
                    replied = True
                    break
                except socket.timeout:
                    print(f"  Node {node['id']} not responding, trying another node...")
                    time.sleep(0.5)
                except Exception as e:
                    print(f"  Could not reach node {node['id']}: {e}")
            if replied:
                break

        if not replied:
            print("\n  Service temporarily unavailable. Please try again later.")

if __name__ == "__main__":
    run_client()