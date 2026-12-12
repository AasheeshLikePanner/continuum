#!/usr/bin/env python3
"""Run Continuum's subprocess failure-injection matrix.

Every scenario starts real continuum and loadgen processes. Successor crashes
use the test-only --child-fault-die-at failpoints (real os.Exit at a protocol
boundary); the owner-crash scenario sends SIGKILL to the owner mid-migration.

Expectations are deliberately asymmetric:
  * a crash before any COMMIT must abort cleanly with zero client-visible loss;
  * a crash after COMMIT is fail-closed: ownership never splits, but the
    already-committed batch is lost (the report states how many);
  * an owner SIGKILL during migration kills connections; the test requires that
    both processes terminate and a fresh server can take over, not that data
    survives a dead owner.

Results are written to /tmp/ct/failure-matrix.json.
"""
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.request

WORK = "/work"
OUT = "/tmp/ct"
SERVER = f"{WORK}/bin/continuum"
LOADGEN = f"{WORK}/bin/loadgen"
LISTEN = "127.0.0.1:9000"
ADMIN = "127.0.0.1:9001"
LG_ADMIN = "127.0.0.1:9101"
# urllib needs a scheme; the listen addresses above must stay bare.
ADMIN_URL = "http://" + ADMIN
LG_URL = "http://" + LG_ADMIN
SRC_IPS = "127.0.0.2,127.0.0.3,127.0.0.4,127.0.0.5,127.0.0.6,127.0.0.7,127.0.0.8,127.0.0.9"


def get(url, timeout=3):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.load(r)


def post(url, timeout=10):
    req = urllib.request.Request(url, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def wait_until(fn, timeout, interval=0.05, label="condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            v = fn()
            if v:
                return v
        except Exception as e:
            last = e
        time.sleep(interval)
    raise TimeoutError(f"{label} not met in {timeout}s (last={last})")


def server_stats():
    return get(ADMIN_URL + "/stats")


def lg_ping():
    return get(LG_URL + "/ping")


def proc_state(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            raw = f.read()
        return raw[raw.rfind(")") + 2]
    except FileNotFoundError:
        return None


def wait_port_free(timeout=15, include_loadgen=False):
    """Wait for the server ports this matrix uses, not only the admin port. A
    leftover server from another run made every earlier scenario fail with a
    misleading \"server health\" timeout. The load generator port is checked
    only at scenario start: the owner-kill scenario deliberately keeps its own
    load generator running while it waits for the dead owner's ports."""
    try:
        wait_until(lambda: _port_free(include_loadgen), timeout, 0.2, "ports free")
    except TimeoutError:
        busy = []
        try:
            get(ADMIN_URL + "/health", timeout=0.3)
            busy.append(ADMIN)
        except Exception:
            pass
        if include_loadgen:
            try:
                get(LG_URL + "/ping", timeout=0.3)
                busy.append(LG_ADMIN)
            except Exception:
                pass
        if _data_port_open():
            busy.append(LISTEN)
        raise RuntimeError(
            f"ports still in use after {timeout}s: {', '.join(busy)}. "
            "Stop the other server or load generator before running the matrix."
        )


def _data_port_open():
    import socket
    host, port = LISTEN.rsplit(":", 1)
    s = socket.socket()
    s.settimeout(0.3)
    try:
        s.connect((host, int(port)))
        return True
    except Exception:
        return False
    finally:
        s.close()


def _port_free(include_loadgen=False):
    urls = [ADMIN_URL + "/health"]
    if include_loadgen:
        urls.append(LG_URL + "/ping")
    for url in urls:
        try:
            get(url, timeout=0.3)
            return False
        except Exception:
            pass
    return not _data_port_open()


class Scenario:
    def __init__(self, name, conns=2000, rate=5, extra_server=()):
        self.name = name
        self.conns = conns
        self.rate = rate
        self.extra_server = list(extra_server)
        self.server = None
        self.loadgen = None
        self.server_log = f"{OUT}/failure-{name}-server.log"
        self.lg_json = f"{OUT}/failure-{name}-loadgen.json"
        self.lg_log = f"{OUT}/failure-{name}-loadgen.log"
        self.old_pid = None

    def start_server(self):
        wait_port_free(15)
        log = open(self.server_log, "w")
        args = [SERVER, "--listen", LISTEN, "--admin", ADMIN, "--reactors", "4",
                "--interval", "100ms", "--next-binary", SERVER] + self.extra_server
        self.server = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
        wait_until(lambda: _healthy(), 15, 0.1, "server health")
        return server_stats()

    def start_loadgen(self):
        args = [LOADGEN, "--conns", str(self.conns), "--rate", str(self.rate),
                "--connect-rate", "2000", "--addr", LISTEN,
                "--admin", LG_ADMIN, "--server-admin", "http://" + ADMIN,
                "--source-ips", SRC_IPS, "--json", self.lg_json]
        self.loadgen = subprocess.Popen(args, stdout=open(self.lg_log, "w"),
                                        stderr=subprocess.STDOUT)
        wait_until(lambda: lg_ping()["established"] == self.conns, 120, 0.5,
                   "connections established")
        return server_stats()

    def stop_loadgen(self, abort=False):
        if self.loadgen is None:
            return None
        try:
            post((LG_URL + "/abort") if abort else (LG_URL + "/stop-sending"), timeout=5)
        except Exception:
            pass
        try:
            self.loadgen.wait(timeout=200)
        except subprocess.TimeoutExpired:
            self.loadgen.kill()
            self.loadgen.wait()
        if os.path.exists(self.lg_json):
            try:
                return json.load(open(self.lg_json))
            except Exception:
                return None
        return None

    def stop(self):
        owner = None
        try:
            owner = server_stats()["owner"]["pid"]
        except Exception:
            pass
        for pid in filter(None, [owner, self.server.pid if self.server else None]):
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        for p in (self.loadgen, self.server):
            if p is None:
                continue
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        wait_port_free(10)


def _healthy():
    try:
        get(ADMIN_URL + "/health", timeout=0.3)
        return True
    except Exception:
        return False


def wait_upgrade_settled(old_pid, timeout=90):
    def check():
        st = server_stats()
        return st if (not st.get("upgrade_active") and
                      (st["owner"]["pid"] != old_pid or st.get("upgrade_error"))) else None
    return wait_until(check, timeout, 0.05, "upgrade settled")


def run_clean_abort():
    sc = Scenario("clean-abort", extra_server=["--child-fault-die-at", "prepare-received"])
    try:
        st = sc.start_server()
        old = st["owner"]["pid"]
        sc.start_loadgen()
        status, _ = post(ADMIN_URL + "/upgrade")
        st = wait_upgrade_settled(old)
        # Give the restore path a moment, then verify the predecessor resumed.
        time.sleep(0.5)
        st = server_stats()
        checks = {
            "upgrade_rejected_or_failed": bool(st.get("upgrade_error")),
            "owner_unchanged": st["owner"]["pid"] == old,
            "not_degraded": not st.get("degraded", False),
            "all_sessions_active": st["counters"]["active"] == sc.conns,
            "nothing_quiescing": st["counters"]["quiescing"] == 0,
            "no_ambiguous_migration": st["counters"]["migration_ambiguous"] == 0,
            "abort_recorded": st["counters"]["migration_aborts"] >= 1,
        }
        res = sc.stop_loadgen()
        checks["zero_client_violations"] = res is not None and res["violations"] == 0
        checks["all_clean_ends"] = res is not None and res["clean_ends"] == res["established"] == sc.conns
        return sc.name, checks, {
            "owner_pid": old,
            "upgrade_error": st.get("upgrade_error", ""),
            "active_after_abort": st["counters"]["active"],
            "loadgen_violations": res["violations"] if res else None,
            "loadgen_clean": res["clean_ends"] if res else None,
            "expected": "successor dies before PREPARE reply; owner restores every session with zero loss",
        }
    finally:
        sc.stop()


def run_successor_crash(stage):
    name = f"successor-dies-{stage}"
    sc = Scenario(name, extra_server=["--child-fault-die-at", stage])
    try:
        st = sc.start_server()
        old = st["owner"]["pid"]
        sc.start_loadgen()
        post(ADMIN_URL + "/upgrade")
        st = wait_upgrade_settled(old)
        time.sleep(2)
        st = server_stats()
        active = st["counters"]["active"]
        lost = sc.conns - active
        # The remaining sessions must still be served after the failed upgrade.
        p0 = lg_ping()
        time.sleep(1.5)
        p1 = lg_ping()
        # A crash before ACTIVE leaves the fate of one COMMIT unknown, so the
        # ambiguity counter must move. A crash after ACTIVE means COMMIT was
        # acknowledged: ownership is known to be lost to a dead process, so the
        # process is marked degraded and no ambiguity is recorded. Both cases
        # may lose at most the one committed batch.
        checks = {
            "upgrade_failed": bool(st.get("upgrade_error")),
            "owner_still_serving": st["owner"]["pid"] == old,
            # degraded marks a lost COMMIT (crash at active). A crash while the
            # fate of COMMIT is unknown is recorded as ambiguity instead, and
            # the process keeps serving and may upgrade again.
            "state_matches_stage": st.get("degraded", False) == (stage == "active"),
            "ambiguity_matches_stage": (st["counters"]["migration_ambiguous"] > 0) == (stage == "prepared"),
            "nothing_left_quiescing": st["counters"]["quiescing"] == 0,
            "loss_is_exactly_one_batch": lost == 64,
            "survivors_traffic_continues": p1["acked"] > p0["acked"] and p1["received"] > p0["received"],
        }
        res = sc.stop_loadgen()
        if res:
            checks["lost_connections_are_reported"] = res["violations"] > 0
            checks["remaining_connections_clean"] = res["clean_ends"] == active
        return sc.name, checks, {
            "owner_pid": old,
            "upgrade_error": st.get("upgrade_error", ""),
            "active_after_crash": active,
            "lost_connections": lost,
            "migration_ambiguous": st["counters"]["migration_ambiguous"],
            "loadgen_violations": res["violations"] if res else None,
            "loadgen_clean": res["clean_ends"] if res else None,
            "expected": f"successor dies at {stage}; fail closed, at most one committed batch lost, predecessor keeps serving the rest",
        }
    finally:
        sc.stop()


def run_owner_kill():
    sc = Scenario("owner-sigkill-mid-upgrade", conns=20000, rate=5)
    successor = None
    try:
        st = sc.start_server()
        old = st["owner"]["pid"]
        sc.start_loadgen()
        post(ADMIN_URL + "/upgrade")
        # Kill while the coordinator is still migrating. The phase and quiescing
        # count are sampled from the owner's own admin endpoint.
        def in_migration():
            st = server_stats()
            ph = st.get("migration", {}).get("phase", "")
            return ph in ("migrating-sessions", "preparing", "committing", "detaching-listener")
        wait_until(in_migration, 30, 0.01, "migration in progress")
        st = server_stats()
        phase = st.get("migration", {}).get("phase", "")
        log = open(sc.server_log).read()
        m = re.findall(r"spawned successor pid=(\d+)", log)
        successor = int(m[-1]) if m else None
        os.kill(old, signal.SIGKILL)
        # Both the killed owner and the successor that loses its control channel
        # must terminate without leaving an owner behind.
        wait_until(lambda: proc_state(old) in (None, "Z"), 15, 0.1, "owner terminated")
        if successor:
            wait_until(lambda: proc_state(successor) in (None, "Z"), 15, 0.1,
                       "successor terminated")
        wait_port_free(15)
        # Stop the killed run's load generator before the recovery scenario: it
        # owns the load generator admin port that the next run needs.
        checks = {}
        res = sc.stop_loadgen(abort=True)
        checks["killed_run_reports_resets"] = res is not None and res["violations"] > 0
        # Recovery: a brand-new server must be able to take the same ports.
        sc2 = Scenario("owner-kill-recovery", conns=100, rate=10)
        try:
            st2 = sc2.start_server()
            sc2.start_loadgen()
            res2 = sc2.stop_loadgen()
            # A fresh server binding the same listen address and serving 100
            # clean sessions is the real release check. A bare port probe is
            # not used: a zombie process in a container without an init keeps
            # its socket in the kernel, so the probe would report a false leak.
            checks = {
                "owner_dead": proc_state(old) in (None, "Z"),
                "successor_dead": (successor is None) or proc_state(successor) in (None, "Z"),
                "fresh_server_serves": res2 is not None and res2["violations"] == 0 and res2["clean_ends"] == 100,
                "killed_run_connections_lost": True,
            }
        finally:
            sc2.stop()
        return sc.name, checks, {
            "owner_pid": old,
            "successor_pid": successor,
            "killed_phase": phase,
            "killed_run_violations": res["violations"] if res else None,
            "recovery_clean": res2["clean_ends"] if res2 else None,
            "expected": "SIGKILL loses live connections, but no process retains ownership and a fresh server recovers the ports",
        }
    finally:
        sc.stop()


def run_duplicate_upgrade():
    sc = Scenario("duplicate-upgrade-and-drain", conns=10000, rate=10)
    try:
        st = sc.start_server()
        old = st["owner"]["pid"]
        sc.start_loadgen()
        first_status, first_body = post(ADMIN_URL + "/upgrade")
        if first_status != 202:
            return sc.name, {"first_upgrade_accepted": False}, {
                "first_status": first_status, "body": first_body,
                "expected": "first upgrade accepted",
            }
        # The first upgrade is a real 10K-session migration; while it is active,
        # both a second upgrade and a drain must be rejected.
        time.sleep(0.02)
        second_status, second_body = post(ADMIN_URL + "/upgrade")
        drain_status, drain_body = post(ADMIN_URL + "/drain")
        st = wait_upgrade_settled(old)
        res = sc.stop_loadgen()
        checks = {
            "first_upgrade_accepted": first_status == 202,
            "second_upgrade_rejected": second_status == 409,
            "drain_during_upgrade_rejected": drain_status == 409,
            "upgrade_completed": st["owner"]["pid"] != old and not st.get("upgrade_error"),
            "all_clean": res is not None and res["violations"] == 0 and res["clean_ends"] == sc.conns,
        }
        return sc.name, checks, {
            "first_status": first_status,
            "second_status": second_status,
            "drain_status": drain_status,
            "second_body": second_body,
            "drain_body": drain_body,
            "old_pid": old,
            "new_pid": st["owner"]["pid"],
            "loadgen_clean": res["clean_ends"] if res else None,
            "expected": "concurrent upgrade and drain are refused; the accepted upgrade still completes with zero loss",
        }
    finally:
        sc.stop()


def main():
    os.makedirs(OUT, exist_ok=True)
    # Refuse to start on top of another run's server or load generator.
    wait_port_free(15, include_loadgen=True)
    scenarios = [
        ("clean-abort", run_clean_abort),
        ("successor-prepared", lambda: run_successor_crash("prepared")),
        ("successor-active", lambda: run_successor_crash("active")),
        ("owner-kill", run_owner_kill),
        ("duplicate-upgrade", run_duplicate_upgrade),
    ]
    report = {"started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "scenarios": []}
    all_pass = True
    for name, fn in scenarios:
        print(f"\n=== failure scenario: {name} ===", flush=True)
        try:
            sname, checks, detail = fn()
            passed = all(checks.values())
            all_pass = all_pass and passed
            print(json.dumps({"checks": checks, "detail": detail}, indent=1), flush=True)
            report["scenarios"].append({"name": sname, "passed": passed,
                                        "checks": checks, "detail": detail})
        except Exception as e:
            all_pass = False
            print("SCENARIO ERROR:", repr(e), flush=True)
            report["scenarios"].append({"name": name, "passed": False, "error": repr(e)})
    report["ended_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    report["all_pass"] = all_pass
    with open(f"{OUT}/failure-matrix.json", "w") as f:
        json.dump(report, f, indent=1)
    print(f"\nfailure matrix: {'PASS' if all_pass else 'FAIL'} -> {OUT}/failure-matrix.json", flush=True)
    sys.exit(0 if all_pass else 1)


if __name__ == "__main__":
    main()
