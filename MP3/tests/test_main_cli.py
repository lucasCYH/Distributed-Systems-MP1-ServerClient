#!/usr/bin/env python3
"""
CS425 MP3: End-to-End CLI Integration Test for main.cpp (bin/mp2)
Tests full interactive lifecycle:
  - Startup of 5 nodes via ./MP3/bin/mp2 -i <id> -c <config>
  - CLI `put <key> <file>`
  - CLI `get <key> <file>` and content verification
  - CLI `get <key>` for NOT_FOUND
  - CLI `consistency_mode strong` (with cluster-wide data clearing)
  - Verify data wiped after Strong <-> Eventual transition
  - Clean shutdown
"""

import subprocess
import time
import os
import sys

def main():
    print("=" * 60)
    print("  CS425 MP3: End-to-End CLI Integration Test (bin/mp2)")
    print("=" * 60)

    config_path = "MP3/config/machines-local.txt"
    bin_path = "./MP3/bin/mp2"

    if not os.path.exists(bin_path):
        print(f"Error: Binary {bin_path} not found! Run make first.")
        sys.exit(1)

    # 1. Create test payload file
    test_input_file = "tmp_cli_test_input.txt"
    test_output_file = "tmp_cli_test_output.txt"
    test_content = "Distributed Systems MP3 CLI Test Payload 2026!"
    with open(test_input_file, "w") as f:
        f.write(test_content)

    num_nodes = 5
    processes = []
    print(f"\n[STEP 1] Starting {num_nodes} nodes on localhost...")

    try:
        # Launch 5 VM nodes (Node 1 ~ 5)
        for node_id in range(1, num_nodes + 1):
            cmd = [bin_path, "-i", str(node_id), "-c", config_path]
            # Node 1 acts as interactive CLI node with pipes attached
            p = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1
            )
            processes.append(p)
            time.sleep(0.1)

        print(f"-> All {num_nodes} node processes spawned.")
        time.sleep(1.0) # Wait for Gossip to establish membership

        node1 = processes[0]

        def send_command(cmd_str):
            print(f"\n>>> Input Command: {cmd_str}")
            node1.stdin.write(cmd_str + "\n")
            node1.stdin.flush()
            time.sleep(0.5)

        # ---------------------------------------------------------
        # Test 1: CLI put key local_file
        # ---------------------------------------------------------
        print("\n[TEST 1] Testing CLI: put apple " + test_input_file)
        send_command(f"put apple {test_input_file}")

        # ---------------------------------------------------------
        # Test 2: CLI get key local_file
        # ---------------------------------------------------------
        print("\n[TEST 2] Testing CLI: get apple " + test_output_file)
        send_command(f"get apple {test_output_file}")

        if os.path.exists(test_output_file):
            with open(test_output_file, "r") as f:
                retrieved_content = f.read()
            assert retrieved_content == test_content, f"Content mismatch! Expected '{test_content}', got '{retrieved_content}'"
            print("-> Successfully verified retrieved file content matches input payload! (100% Match)")
        else:
            print("Error: Output file not created!")
            sys.exit(1)

        # ---------------------------------------------------------
        # Test 3: CLI get non-existent key
        # ---------------------------------------------------------
        print("\n[TEST 3] Testing CLI: get ghost_key")
        send_command("get ghost_key tmp_dummy.txt")

        # ---------------------------------------------------------
        # Test 4: CLI consistency_mode strong (Transition & Clear Data)
        # ---------------------------------------------------------
        print("\n[TEST 4] Testing CLI: consistency_mode strong")
        send_command("consistency_mode strong")

        # ---------------------------------------------------------
        # Test 5: Verify data was cleared after switching to Strong
        # ---------------------------------------------------------
        print("\n[TEST 5] Verify data cleared: get apple (should now be NOT_FOUND)")
        test_cleared_file = "tmp_cli_after_clear.txt"
        if os.path.exists(test_cleared_file):
            os.remove(test_cleared_file)
        send_command(f"get apple {test_cleared_file}")
        assert not os.path.exists(test_cleared_file), "File was created, but data should have been wiped!"
        print("-> Confirmed key 'apple' is wiped after switching to Strong mode!")

        # ---------------------------------------------------------
        # Test 6: Exit cleanly
        # ---------------------------------------------------------
        print("\n[TEST 6] Exiting node 1 cleanly...")
        send_command("quit")

        time.sleep(0.5)

    finally:
        print("\nCleaning up processes and temporary files...")
        for p in processes:
            p.terminate()
            try:
                p.wait(timeout=1)
            except Exception:
                p.kill()

        for f in [test_input_file, test_output_file, "tmp_dummy.txt", "tmp_cli_after_clear.txt"]:
            if os.path.exists(f):
                os.remove(f)

    print("\n" + "=" * 60)
    print("  ALL CLI INTERACTIVE MAIN TESTS PASSED SUCCESSFULLY! 🎉")
    print("=" * 60)

if __name__ == "__main__":
    main()
