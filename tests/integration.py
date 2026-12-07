"""Integration tests for raftd: real processes, real UDP, real crashes.

Starts a cluster of three nodes on 127.0.0.1, then checks that it elects a
leader, replicates writes, survives the leader being killed, lets a
restarted node catch up, keeps a partitioned leader from committing, and
keeps its data across a restart of every node.

Usage: python3 tests/integration.py ./raftd [wrapper...]
"""
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

APP = sys.argv[1]
WRAPPER = sys.argv[2:]
SLOW = 4 if WRAPPER else 1  # valgrind makes everything slower
N = 3
failures = []
work = tempfile.mkdtemp(prefix="raft-test-")
base = random.randint(20000, 50000)
PORTS = [base + i for i in range(N)]
procs = [None] * N


def check(name, ok, detail=""):
    print(("ok:   " if ok else "FAIL: ") + name + ("" if ok else f"\n{detail}"))
    if not ok:
        failures.append(name)


def start(i):
    log = open(os.path.join(work, f"node{i}.log"), "a")
    procs[i] = subprocess.Popen(WRAPPER + [APP, str(i), work] + [str(p) for p in PORTS],
                                stdout=log, stderr=log)


def kill(i):
    procs[i].send_signal(signal.SIGKILL)  # a crash: no chance to clean up
    procs[i].wait()
    procs[i] = None


def ask(i, text, timeout=0.5, kind="C"):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.settimeout(timeout * SLOW)
    try:
        s.sendto((kind + text).encode(), ("127.0.0.1", PORTS[i]))
        if kind == "X":
            return None
        return s.recv(1000).decode()
    except socket.timeout:
        return None
    finally:
        s.close()


def status(i):
    reply = ask(i, "status")
    if reply is None:
        return None
    words = reply.split()
    return {words[k]: words[k + 1] for k in range(0, len(words), 2)}


def leader(alive, deadline=10):
    """The one live node that says it leads, once the others agree on its term."""
    end = time.time() + deadline * SLOW
    while time.time() < end:
        st = {i: status(i) for i in alive}
        leaders = [i for i, s in st.items() if s and s["role"] == "leader"]
        terms = {s["term"] for s in st.values() if s}
        if len(leaders) == 1 and len(terms) == 1:
            return leaders[0], st
        time.sleep(0.05)
    return None, {i: status(i) for i in alive}


def client(cmd, alive, deadline=10):
    """Sends a command, following redirects and retrying, as a client would."""
    end = time.time() + deadline * SLOW
    target = alive[0]
    while time.time() < end:
        reply = ask(target, cmd, timeout=1)
        if reply is None or reply in ("retry", "busy"):
            target = random.choice(alive)
            continue
        if reply.startswith("redirect"):
            hint = int(reply.split()[1])
            target = hint if hint in alive else random.choice(alive)
            time.sleep(0.05)
            continue
        return reply
    return None


def converged(alive, deadline=10):
    end = time.time() + deadline * SLOW
    while time.time() < end:
        st = [status(i) for i in alive]
        if all(st) and len({(s["log"], s["commit"], s["applied"]) for s in st}) == 1:
            return True, st
        time.sleep(0.1)
    return False, st


try:
    for i in range(N):
        start(i)
    everyone = list(range(N))

    # 1. An election.
    lead, st = leader(everyone)
    check("the cluster elects exactly one leader", lead is not None, str(st))

    # 2. Writes and reads through any node.
    results = [client(f"set key{k} value{k}", everyone) for k in range(20)]
    reads = [client(f"get key{k}", everyone) for k in range(20)]
    check("20 writes succeed, and reads return them",
          results == ["ok"] * 20 and reads == [f"value{k}" for k in range(20)], f"{results}\n{reads}")
    ok, st = converged(everyone)
    check("every node holds the same log, committed and applied", ok, str(st))

    # 3. The leader crashes.
    # (Ask again: under load, the cluster may have held another election.)
    old, st = leader(everyone)
    old_term = int(st[old]["term"])
    kill(old)
    rest = [i for i in everyone if i != old]
    lead, st = leader(rest)
    check("after the leader is killed, the others elect a new one in a later term",
          lead is not None and int(st[lead]["term"]) > old_term, str(st))
    check("the data survives the leader's crash", client("get key7", rest) == "value7")
    check("writes still succeed with two of three nodes", client("set after crash", rest) == "ok")

    # 4. The old leader comes back and catches up.
    start(old)
    ok, st = converged(everyone)
    check("the restarted node catches up with the log", ok, str(st))

    # 5. A partition: the leader is cut off from the other two.
    lead, _ = leader(everyone)
    others = [i for i in everyone if i != lead]
    ask(lead, "drop " + " ".join(map(str, others)), kind="X")
    for i in others:
        ask(i, f"drop {lead}", kind="X")
    new, st = leader(others)
    check("the majority side elects its own leader", new is not None, str(st))
    stale = ask(lead, "set split brain", timeout=1.5)
    check("the cut-off leader cannot commit a write", stale is None, str(stale))
    check("the majority side accepts writes", client("set split majority", others) == "ok")
    for i in everyone:
        ask(i, "heal", kind="X")
    ok, st = converged(everyone)
    check("after healing, the old leader follows and the logs agree", ok, str(st))
    check("the cut-off leader's write was replaced", client("get split", everyone) == "majority")

    # 6. Every node restarts; the data is on disk.
    for i in everyone:
        kill(i)
    for i in everyone:
        start(i)
    lead, st = leader(everyone)
    reads = [client(f"get key{k}", everyone) for k in (0, 10, 19)]
    check("after all nodes restart, a leader is elected and the data is intact",
          lead is not None and reads == ["value0", "value10", "value19"], f"{st}\n{reads}")

    print("---- status of each node ----")
    for i in everyone:
        print(ask(i, "status"))
    print("---- end of samples ----")
finally:
    for p in procs:
        if p is not None:
            p.kill()
            p.wait()
    shutil.rmtree(work)

if failures:
    print(f"{len(failures)} integration test(s) failed.")
    sys.exit(1)
print("All integration tests passed.")
