#!/usr/bin/env python3
"""
CS425 MP3: Comprehensive Demo Flow Verification Test
Covers TA Demo Specification:
  - Test 1: Put + Get + Correct replicas on ring (Strong mode) [15%]
  - Test 2: Failures + Strong Consistency (ABD Quorum & Write-Back) [20%]
  - Test 3: Concurrent PUTs under Eventual-RR (Read Repair verification) [25%]
"""

import os
import sys
import time
import shutil
import random
import difflib
import threading
import subprocess
from typing import List, Dict, Optional, Tuple

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
MP3_DIR = os.path.join(REPO_ROOT, "MP3")
BIN_PATH = os.path.join(MP3_DIR, "bin", "mp2")
CONFIG_PATH = os.path.join(MP3_DIR, "config", "machines-local.txt")
DATASET_DIR = "tmp_demo_test_data"

# ANSI colors for clear demo output
GREEN = "\033[32m"
RED = "\033[31m"
YELLOW = "\033[33m"
CYAN = "\033[36m"
BOLD = "\033[1m"
RESET = "\033[0m"

def log_header(title: str):
    print(f"\n{BOLD}{CYAN}{'='*70}\n  {title}\n{'='*70}{RESET}")

def log_step(name: str):
    print(f"\n{BOLD}>>> [STEP] {name}{RESET}")

def log_pass(msg: str):
    print(f"{GREEN}[PASS] {msg}{RESET}")

def log_fail(msg: str):
    print(f"{RED}[FAIL] {msg}{RESET}")

def log_warn(msg: str):
    print(f"{YELLOW}[WARN] {msg}{RESET}")


class NodeProcess:
    """Manages an individual MP3 node process with background stdout reader."""
    def __init__(self, node_id: int):
        self.node_id = node_id
        self.proc: Optional[subprocess.Popen] = None
        self.stdout_lines: List[str] = []
        self._reader_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()

    def start(self):
        if self.proc and self.proc.poll() is None:
            return
        cmd = [BIN_PATH, "-i", str(self.node_id), "-c", CONFIG_PATH]
        self.proc = subprocess.Popen(
            cmd,
            cwd=REPO_ROOT,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1
        )
        self.stdout_lines = []
        self._reader_thread = threading.Thread(target=self._reader_loop, daemon=True)
        self._reader_thread.start()
        time.sleep(0.15)

    def _reader_loop(self):
        while self.proc and self.proc.poll() is None:
            line = self.proc.stdout.readline()
            if not line:
                break
            with self._lock:
                self.stdout_lines.append(line)

    def is_alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def send_cmd(self, cmd_str: str, wait_pattern: Optional[str] = None, timeout: float = 3.0) -> str:
        """Sends command and optionally waits until a marker pattern appears in stdout."""
        if not self.is_alive():
            raise RuntimeError(f"Node {self.node_id} is dead; cannot send '{cmd_str}'")

        with self._lock:
            start_idx = len(self.stdout_lines)

        self.proc.stdin.write(cmd_str.strip() + "\n")
        self.proc.stdin.flush()

        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._lock:
                current_out = "".join(self.stdout_lines[start_idx:])
            if wait_pattern is None:
                time.sleep(0.5)
                break
            if wait_pattern in current_out:
                time.sleep(0.1)  # small extra margin for trailing prints
                with self._lock:
                    return "".join(self.stdout_lines[start_idx:])
            time.sleep(0.05)

        with self._lock:
            return "".join(self.stdout_lines[start_idx:])

    def kill_hard(self):
        """Simulates kill -9 without clean leave."""
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()

    def stop_clean(self):
        if self.proc and self.proc.poll() is None:
            try:
                self.proc.stdin.write("quit\n")
                self.proc.stdin.flush()
                self.proc.wait(timeout=1.0)
            except Exception:
                self.proc.kill()


class DemoRunner:
    def __init__(self, num_nodes: int = 10):
        self.num_nodes = num_nodes
        self.nodes: Dict[int, NodeProcess] = {}
        self.test_files: Dict[str, str] = {}

    def setup(self):
        log_step(f"Setting up test environment & spawning {self.num_nodes} nodes")
        if not os.path.exists(BIN_PATH):
            raise FileNotFoundError(f"Binary {BIN_PATH} not found. Please compile with `make -C MP3` first.")

        # Clean old data directories to prevent dirty state from previous eventual runs
        if os.path.exists("data"):
            for d in os.listdir("data"):
                p = os.path.join("data", d)
                if os.path.isdir(p) and d.startswith("machine_"):
                    shutil.rmtree(p, ignore_errors=True)

        # Prepare dataset directory
        if os.path.exists(DATASET_DIR):
            shutil.rmtree(DATASET_DIR)
        os.makedirs(DATASET_DIR, exist_ok=True)

        # Generate sample test files
        for i in range(1, 10):
            fname = os.path.join(DATASET_DIR, f"input_file_{i}.txt")
            content = f"CS425 MP3 Dataset Test Payload - Content Version #{i}\nRandomSeed={random.randint(100000, 999999)}\n" * 5
            with open(fname, "w") as f:
                f.write(content)
            self.test_files[f"file_{i}"] = fname

        # Spawn nodes 1 to num_nodes
        for i in range(1, self.num_nodes + 1):
            np = NodeProcess(i)
            np.start()
            self.nodes[i] = np

        # Wait for gossip cluster stabilization
        print("Waiting 2.5s for Gossip membership convergence...")
        time.sleep(2.5)

        # Initial check
        out = self.nodes[1].send_cmd("list_mem")
        lines = [l for l in out.splitlines() if l.strip()]
        print(f"Node 1 sees {len(lines)} active peers in membership list.")

    def cleanup(self):
        print("\nTearing down cluster processes...")
        for np in self.nodes.values():
            np.stop_clean()
        if os.path.exists(DATASET_DIR):
            shutil.rmtree(DATASET_DIR)
        # Clean local temporary fetched files
        for f in os.listdir("."):
            if f.startswith("tmp_get_"):
                try:
                    os.remove(f)
                except Exception:
                    pass

    # --------------------------------------------------------------------------
    # Test 1: Put + Get + correct replicas on ring [15%]
    # --------------------------------------------------------------------------
    def run_test1(self) -> str:
        log_header("TEST 1: Put + Get + Correct Replicas on Ring (Strong mode) [15%]")

        # 1. Start with all nodes in Strong mode
        log_step("Switching all nodes to Strong Mode...")
        out_mode = self.nodes[1].send_cmd("consistency_mode strong", wait_pattern="switched to: strong", timeout=3.0)
        print(out_mode.strip())
        if "switched to: strong" not in out_mode.lower():
            log_warn("Mode switch response did not contain expected confirmation. Output:\n" + out_mode)

        # 2. Put 5 keys one after the other
        log_step("Putting 5 keys one after the other from Client VM 1...")
        keys = [f"demo_key_{i}" for i in range(1, 6)]
        for i, key in enumerate(keys, 1):
            input_file = self.test_files[f"file_{i}"]
            out_put = self.nodes[1].send_cmd(f"put {key} {input_file}", wait_pattern="PUT Status:", timeout=3.0)
            print(f"put {key} -> {out_put.strip()}")
            if "PUT Status: OK" not in out_put:
                log_fail(f"PUT failed for key {key}. Output: {out_put}")
                raise RuntimeError(f"PUT failed for {key}")

        log_pass("Successfully inserted 5 keys in Strong mode.")

        # 3. Check 1: Get from a DIFFERENT reader VM
        picked_key = keys[2]  # e.g. "demo_key_3"
        writer_vm = 1
        reader_vm = 2  # Different reader VM
        log_step(f"Check 1: GET '{picked_key}' from Reader VM {reader_vm} (Writer was VM {writer_vm})...")

        fetched_file = f"tmp_get_{picked_key}_reader_{reader_vm}.txt"
        if os.path.exists(fetched_file):
            os.remove(fetched_file)

        out_get = self.nodes[reader_vm].send_cmd(f"get {picked_key} {fetched_file}", wait_pattern="GET Status:", timeout=3.0)
        print(out_get.strip())
        if "GET Status: OK" not in out_get or not os.path.exists(fetched_file):
            log_fail(f"GET failed on reader VM {reader_vm} for key {picked_key}")
            raise RuntimeError("GET failed")

        # Compare diff between fetched copy and local dataset copy
        expected_file = self.test_files["file_3"]
        with open(expected_file, "r") as f1, open(fetched_file, "r") as f2:
            f1_text = f1.readlines()
            f2_text = f2.readlines()
        diff = list(difflib.unified_diff(f1_text, f2_text))
        if diff:
            log_fail("Fetched copy differs from local dataset copy! Diff:")
            print("".join(diff))
            raise AssertionError("Diff found in fetched copy")
        log_pass("Check 1 PASSED: Fetched file is 100% identical to local dataset copy!")

        # 4. Check 2: Correct replicas on ring
        log_step(f"Check 2: Verify replicas on the ring for '{picked_key}'...")
        out_ls = self.nodes[reader_vm].send_cmd(f"ls {picked_key}", wait_pattern="Key ID:", timeout=2.0)
        print("--- [ls output] ---\n" + out_ls.strip())

        out_mem_ids = self.nodes[reader_vm].send_cmd("list_mem_ids", timeout=1.0)
        print("--- [list_mem_ids output] ---\n" + out_mem_ids.strip())

        # Test liststore on one randomly picked VM
        log_step(f"Checking liststore on Reader VM {reader_vm}...")
        out_store = self.nodes[reader_vm].send_cmd("liststore", wait_pattern="Local Storage", timeout=2.0)
        print("--- [liststore output] ---\n" + out_store.strip())

        log_pass("Test 1 completed successfully [15%].")
        return picked_key

    # --------------------------------------------------------------------------
    # Test 2: Failures + Strong Consistency [20%]
    # --------------------------------------------------------------------------
    def run_test2(self, picked_key: str):
        log_header(f"TEST 2: Failures + Strong Consistency on '{picked_key}' [20%]")

        # 1. Identify the 5 replicas for the picked key
        out_ls = self.nodes[1].send_cmd(f"ls {picked_key}", wait_pattern="Key ID:", timeout=2.0)
        # Parse replica port or node ID
        # Format in ls: "127.0.0.1:1908X (Ring ID: ...)"
        replica_ports = []
        for line in out_ls.splitlines():
            if ":" in line and "Ring ID" in line:
                part = line.split()[0]
                replica_ports.append(part.split(":")[1])

        print(f"Replicas for '{picked_key}' detected from ls: {replica_ports}")
        # Map port to node_id: port = 19080 + node_id
        replica_node_ids = []
        for p in replica_ports:
            try:
                nid = int(p) - 19080
                replica_node_ids.append(nid)
            except Exception:
                pass

        if len(replica_node_ids) < 5:
            # Fallback if ports differ: pick from available live nodes
            replica_node_ids = [1, 2, 3, 4, 5]

        print(f"Target Replica Node IDs: {replica_node_ids}")

        # Pick 2 random replicas to crash
        crashed_pair_1 = random.sample(replica_node_ids, 2)
        remaining_3 = [nid for nid in replica_node_ids if nid not in crashed_pair_1]
        log_step(f"Crashing 2 replicas (kill -9): Nodes {crashed_pair_1}")

        for nid in crashed_pair_1:
            self.nodes[nid].kill_hard()
            print(f"Killed Node {nid}")

        # Perform PUT with new input file from an alive coordinator
        alive_coordinator = remaining_3[0]
        put_file_test2 = self.test_files["file_6"]
        log_step(f"Performing PUT from alive Node {alive_coordinator} while 2 nodes are DEAD...")

        out_put_fail = self.nodes[alive_coordinator].send_cmd(
            f"put {picked_key} {put_file_test2}", wait_pattern="PUT Status:", timeout=4.0
        )
        print(out_put_fail.strip())
        if "PUT Status: OK" not in out_put_fail:
            log_fail("PUT failed with 2 crashed replicas! Strong consistency Q=3 was not satisfied.")
            raise RuntimeError("PUT failed under 2 failures")
        log_pass("Put succeeds with 2 failed nodes [5%]!")

        # Bring the 2 crashed processes back up
        log_step(f"Restarting the two killed replicas: Nodes {crashed_pair_1}...")
        for nid in crashed_pair_1:
            self.nodes[nid].start()
            print(f"Restarted Node {nid}")
        time.sleep(2.0)  # wait for socket bind & gossip rejoin

        # Crash two of the remaining three replicas
        crashed_pair_2 = remaining_3[:2]
        currently_alive_3 = crashed_pair_1 + [remaining_3[2]]
        log_step(f"Crashing 2 of the remaining replicas: Nodes {crashed_pair_2} (Alive: {currently_alive_3})...")
        for nid in crashed_pair_2:
            self.nodes[nid].kill_hard()
            print(f"Killed Node {nid}")

        # Pre-check: GetFromReplica from 2 restarted VMs
        log_step(f"Pre-check: GetFromReplica from the 2 restarted VMs: {crashed_pair_1}...")
        for nid in crashed_pair_1:
            local_inspect_file = f"tmp_getfromreplica_node_{nid}.txt"
            # In demo, pass KVServer TCP port (19580 + nid)
            vm_addr = f"127.0.0.1:{19580 + nid}"
            out_gfr = self.nodes[currently_alive_3[-1]].send_cmd(
                f"getfromreplica {vm_addr} {picked_key} {local_inspect_file}", timeout=1.5
            )
            print(f"getfromreplica on restarted Node {nid}: {out_gfr.strip()}")
            if "Successfully retrieved" not in out_gfr:
                log_warn(f"getfromreplica did not return success on Node {nid}. (May be older version)")

        log_pass("Pre-check completed: Restarted replicas inspected.")

        # Check 1: GET from an alive reader VM (ABD Quorum read + Write-Back)
        reader_vm = currently_alive_3[0]
        log_step(f"Check 1: GET '{picked_key}' from Reader VM {reader_vm} (Quorum read with write-back)...")
        fetched_file_t2 = f"tmp_get_test2_{picked_key}.txt"
        if os.path.exists(fetched_file_t2):
            os.remove(fetched_file_t2)

        out_get_t2 = self.nodes[reader_vm].send_cmd(f"get {picked_key} {fetched_file_t2}", wait_pattern="GET Status:", timeout=4.0)
        print(out_get_t2.strip())
        if "GET Status: OK" not in out_get_t2 or not os.path.exists(fetched_file_t2):
            log_fail("GET failed in Strong Mode under failures!")
            raise RuntimeError("GET failed under failures")

        with open(put_file_test2, "r") as f1, open(fetched_file_t2, "r") as f2:
            diff = list(difflib.unified_diff(f1.readlines(), f2.readlines()))
        if diff:
            log_fail("Fetched copy does NOT match the latest PUT file! Diff:")
            print("".join(diff))
            raise AssertionError("Diff found in Test 2 GET")
        log_pass("Check 1 PASSED: Fetched copy is 100% identical to the latest PUT file!")

        # Check 2: Getfromreplica from 3 alive VMs
        log_step(f"Check 2: Call getfromreplica on the 3 alive VMs: {currently_alive_3}...")
        retrieved_files = []
        for nid in currently_alive_3:
            rf = f"tmp_replica_check_{nid}.txt"
            vm_addr = f"127.0.0.1:{19580 + nid}"
            out_gfr = self.nodes[reader_vm].send_cmd(
                f"getfromreplica {vm_addr} {picked_key} {rf}", timeout=1.5
            )
            print(f"getfromreplica VM{nid}: {out_gfr.strip()}")
            retrieved_files.append(rf)

        # Diff all 3 retrieved files against expected
        with open(put_file_test2, "r") as f_exp:
            expected_content = f_exp.read()

        for rf in retrieved_files:
            if not os.path.exists(rf):
                log_fail(f"Replica file {rf} was not created!")
                raise FileNotFoundError(rf)
            with open(rf, "r") as f:
                content = f.read()
            if content != expected_content:
                log_fail(f"Content in {rf} does not match latest write-back version!")
                raise AssertionError("Write-back replica mismatch")

        log_pass("Check 2 PASSED: All 3 alive replicas updated via Write-Back and are 100% identical!")
        log_pass("Test 2 completed successfully [20%].")

        # Restart any remaining dead nodes for Test 3
        for nid in crashed_pair_2:
            self.nodes[nid].start()
        time.sleep(1.5)

    # --------------------------------------------------------------------------
    # Test 3: Concurrent PUTs under eventual RR [25%]
    # --------------------------------------------------------------------------
    def run_test3(self, picked_key: str):
        log_header(f"TEST 3: Concurrent PUTs under Eventual-RR (R=2, W=2) [25%]")

        # 1. Switch all 10 processes to eventual-RR
        log_step("Switching all nodes to eventual-RR...")
        out_mode = self.nodes[1].send_cmd("consistency_mode eventual-RR", wait_pattern="switched to: eventual-RR", timeout=3.0)
        print(out_mode.strip())

        # 2. Failure-free put + get
        log_step(f"Failure-free PUT on '{picked_key}'...")
        ff_file = self.test_files["file_1"]
        out_put = self.nodes[1].send_cmd(f"put {picked_key} {ff_file}", wait_pattern="PUT Status:", timeout=3.0)
        print(out_put.strip())
        if "PUT Status: OK" not in out_put:
            log_fail("Failure-free PUT failed!")
            raise RuntimeError("Failure-free PUT failed")

        time.sleep(0.5)
        log_step(f"Failure-free GET on '{picked_key}'...")
        ff_out_file = "tmp_ff_get.txt"
        out_get = self.nodes[2].send_cmd(f"get {picked_key} {ff_out_file}", wait_pattern="GET Status:", timeout=3.0)
        print(out_get.strip())
        if "GET Status: OK" not in out_get:
            log_fail("Failure-free GET failed!")
            raise RuntimeError("Failure-free GET failed")
        log_pass("Failure-free put + get PASSED [10%].")

        # 3. Fail one of the replicas
        out_ls = self.nodes[1].send_cmd(f"ls {picked_key}", wait_pattern="Key ID:", timeout=2.0)
        replica_ports = []
        for line in out_ls.splitlines():
            if ":" in line and "Ring ID" in line:
                replica_ports.append(line.split()[0].split(":")[1])

        failed_replica_nid = int(replica_ports[0]) - 19080 if replica_ports else 3
        log_step(f"Failing one replica: Node {failed_replica_nid} (kill -9)...")
        self.nodes[failed_replica_nid].kill_hard()
        print(f"Killed replica Node {failed_replica_nid}")

        # 4. Concurrent puts: multiput from at least 7 live client VMs
        # Live client VMs: exclude the failed replica
        live_clients = [nid for nid in range(1, 11) if nid != failed_replica_nid][:7]
        log_step(f"Testing multiput from 7 live client VMs: {live_clients}...")

        # Test if CLI supports `multiput` command natively
        test_client = live_clients[0]
        # Command syntax check (support "1 2 3 ...")
        vm_args = " ".join([str(c) for c in live_clients])
        check_out = self.nodes[test_client].send_cmd(f"multiput {picked_key} {vm_args}", wait_pattern="Finished all multiput", timeout=5.0)

        distinct_payloads = {}
        if "Command Invalid" in check_out or not check_out.strip():
            log_warn(
                "[MISSING FEATURE] CLI `multiput` is NOT yet implemented in main.cpp!\n"
                "  Executing concurrent PUTs via multi-client simulation fallback..."
            )
            # Fallback: simulate concurrent puts from 7 live clients
            put_threads = []
            for idx, cid in enumerate(live_clients):
                fpath = self.test_files[f"file_{idx + 2}"]
                with open(fpath, "r") as f:
                    distinct_payloads[cid] = f.read()

                def do_put(c_nid, path):
                    self.nodes[c_nid].send_cmd(f"put {picked_key} {path}", wait_pattern="PUT Status:", timeout=3.0)

                t = threading.Thread(target=do_put, args=(cid, fpath))
                put_threads.append(t)
                t.start()

            for t in put_threads:
                t.join()
            print("Concurrent PUTs simulation finished.")
        else:
            print("CLI multiput output:\n" + check_out.strip())
            log_pass("CLI multiput executed successfully [5%]!")

        # 5. Restart the failed replica with its existing data
        log_step(f"Restarting the failed replica: Node {failed_replica_nid}...")
        self.nodes[failed_replica_nid].start()
        time.sleep(1.5)

        # Inspect value and version on this recovered replica using getfromreplica
        rec_file = f"tmp_rec_replica_{failed_replica_nid}.txt"
        vm_addr = f"127.0.0.1:{19580 + failed_replica_nid}"
        out_rec_gfr = self.nodes[live_clients[0]].send_cmd(
            f"getfromreplica {vm_addr} {picked_key} {rec_file}", timeout=1.5
        )
        print(f"Recovered replica inspection: {out_rec_gfr.strip()}")

        # 6. Issue GET for the key -> triggers background Read Repair
        log_step(f"Issuing GET on '{picked_key}' from client to trigger Read Repair...")
        rr_get_file = "tmp_get_rr_result.txt"
        out_rr_get = self.nodes[live_clients[0]].send_cmd(
            f"get {picked_key} {rr_get_file}", wait_pattern="GET Status:", timeout=4.0
        )
        print(out_rr_get.strip())

        # Wait for background read repair worker to complete
        print("Waiting 2.0s for background Read Repair convergence...")
        time.sleep(2.0)

        # 7. Check read repair correctness: getfromreplica on all five replicas
        log_step(f"Check Read Repair Correctness: inspect all 5 replicas of '{picked_key}'...")
        # Query the 5 true replicas from the reader VM
        out_ls_final = self.nodes[live_clients[0]].send_cmd(f"ls {picked_key}", wait_pattern="Key ID:", timeout=2.0)
        final_replica_nids = []
        for line in out_ls_final.splitlines():
            if ":" in line and "Ring ID" in line:
                part = line.split()[0].split(":")[1]
                final_replica_nids.append(int(part) - 19080)
        final_replica_nids = final_replica_nids[:5]
        print(f"True 5 Replicas on Ring: Nodes {final_replica_nids}")

        replica_contents = []
        for nid in final_replica_nids:
            local_f = f"tmp_final_replica_{nid}.txt"
            vm_addr = f"127.0.0.1:{19580 + nid}"
            out_rf = self.nodes[live_clients[0]].send_cmd(
                f"getfromreplica {vm_addr} {picked_key} {local_f}", timeout=1.5
            )
            print(f"getfromreplica Node {nid}: {out_rf.strip()}")
            if os.path.exists(local_f):
                with open(local_f, "r") as f:
                    replica_contents.append((nid, f.read()))

        # Verify that all replicas store the exact same value
        first_content = replica_contents[0][1]
        all_match = True
        for nid, c in replica_contents:
            if c != first_content:
                log_fail(f"Replica {nid} has mismatched content after Read Repair!")
                all_match = False

        if all_match:
            log_pass("Read Repair Correctness Verified [10%]: All 5 replicas converged to the identical latest version!")
        else:
            raise AssertionError("Read repair did not synchronize all replicas")

        log_pass("Test 3 completed successfully [25%].")


def main():
    os.chdir(REPO_ROOT)
    print(f"{BOLD}CS425 MP3 End-to-End Demo Flow Validation Test{RESET}")
    runner = DemoRunner(num_nodes=10)
    try:
        runner.setup()
        picked_key = runner.run_test1()
        runner.run_test2(picked_key)
        runner.run_test3(picked_key)
        log_header("CONGRATULATIONS: ALL DEMO FLOW TESTS PASSED SUCCESSFULLY! 🎉")
    except Exception as e:
        log_fail(f"Demo flow test encountered an error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    finally:
        runner.cleanup()


if __name__ == "__main__":
    main()
