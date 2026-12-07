"""The gateway's background threads outlive transient errors, as the daemon's do (background_threads_test.py). A log
write that raised (ENOSPC on a full or over-quota log filesystem) ended whichever thread logged it: the health poller,
and with it every node's liveness, or the admission dispatcher, and with it the queue. Here, with no node (stub probes
and a stub create stand in):

  - the log's own write fails with ENOSPC: nothing raises, and the first line after recovery is `log_dropped`
  - the health poller (discover) meets ENOSPC on node_up and a malformed answer from one node: it keeps running, the
    other node is still taken, and a raising round (the address list, the admission reconcile) is logged once and the
    next round runs
  - the status thread meets a health record it cannot format: it keeps running
  - the admission dispatcher meets a pass that raises, and a create thread that cannot start: it keeps running, the
    entry goes back to the head of the queue, and it is admitted once the fault clears
  - a thread function that raises is restarted (`thread_died`, restarts=1); a thread whose last iteration is old
    reports stale
  - GET /v1/health carries `threads`

usage: python3 tests/gateway_threads_test.py      (about 10 s)
"""
import argparse, collections, errno, json, os, re, sys, threading, time, urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "gateway"))
import gateway  # noqa: E402
import admission  # noqa: E402

fails = []


def check(name, ok, detail=""):
    print("%-36s %s %s" % (name, "PASS" if ok else "FAIL", str(detail)[:300]), flush=True)
    if not ok:
        fails.append(name)


def wait_for(cond, secs):
    t0 = time.time()
    while time.time() - t0 < secs:
        if cond():
            return True
        time.sleep(0.01)
    return cond()


def enospc():
    return OSError(errno.ENOSPC, "No space left on device")


class FlakyLog(gateway.Log):
    """The gateway's Log with its write() replaced: lines kept in memory, or ENOSPC while `full`."""
    def __init__(self):
        gateway.Log.__init__(self, None)
        self.lines, self.full = [], False

    def _write(self, data):
        if self.full:
            raise enospc()
        self.lines.append(data.decode())

    def events(self, ev):
        return [ln for ln in self.lines if ln.split(" ", 2)[1:2] == [ev]]


class StubAdmission:
    enabled = False

    def __init__(self):
        self.reconciles, self.fail = 0, False

    def reconcile(self, used, t):
        if self.fail:
            raise RuntimeError("injected reconcile failure")
        self.reconciles += 1


def health(key, n=0):
    return {"key": key, "node": key, "n_sandboxes": n, "starting": 0, "n_stopped": 0, "free_bytes": 0, "n_cpus": 4}


def stub_gateway():
    gw = gateway.Gateway.__new__(gateway.Gateway)  # no __init__: no token file, pool or admission thread
    gw.a = argparse.Namespace(backends="", registry_dir="", no_daytona_api=True)
    gw.token = "t"
    gw.nodes, gw.drained, gw.lock, gw.counters = {}, set(), threading.Lock(), collections.Counter()
    gw.adm = StubAdmission()
    gw.DISCOVER_SEC = 0.02
    gw.STATUS_SEC = 0.01
    return gw


log = gateway.LOG = FlakyLog()
gateway.THREADS = threads = gateway.Threads()

# --- the log itself: a failed write is dropped and counted, never raised
log.full = True
try:
    gateway.LOG("probe", x=1)
    gateway.LOG("probe", x=2)
    raised = None
except Exception as e:
    raised = e
log.full = False
gateway.LOG("probe", x=3)
check("log_write_enospc_not_raised", raised is None, repr(raised))
check("log_dropped_after_recovery", any("log_dropped lines=2" in ln for ln in log.lines), log.lines[-2:])

# --- discover: ENOSPC while node_up is logged, one malformed answer, then raising rounds
gw = stub_gateway()
A, B = ("10.0.0.1", 1), ("10.0.0.2", 2)
answers = {A: ("ok", health("ja")), B: ("ok", {"no": "key"})}
addr_fail = {"on": False}


def addresses():
    if addr_fail["on"]:
        raise enospc()
    return [A, B]


gw.addresses = addresses
gw.probe = lambda addr, out: out.__setitem__(addr, answers[addr])
log.full = True
threads.start("discover", gw.discover, period=gw.DISCOVER_SEC)
check("discover_takes_good_node", wait_for(lambda: "ja" in gw.nodes, 5), sorted(gw.nodes))
log.full = False
check("discover_bad_answer_logged", wait_for(lambda: any("step=\"answer\"" in ln
                                                         for ln in log.events("discover_error")), 5),
      threads.st["discover"]["last_error"])
answers[B] = ("ok", health("jb"))
check("discover_takes_fixed_node", wait_for(lambda: "jb" in gw.nodes, 5), sorted(gw.nodes))
check("discover_reconciles", wait_for(lambda: gw.adm.reconciles > 0, 5))

gw.adm.fail = True
errs = threads.st["discover"]["errors"]
check("discover_reconcile_error_recorded", wait_for(lambda: threads.st["discover"]["errors"] > errs + 2, 5))
gw.adm.fail = False
addr_fail["on"] = True
errs = threads.st["discover"]["errors"]
check("discover_round_error_recorded", wait_for(lambda: threads.st["discover"]["errors"] > errs + 2, 5))
st = threads.report()["discover"]
check("discover_alive_while_failing", st["alive"] and st["restarts"] == 0 and st["consecutive_errors"] > 0, st)
addr_fail["on"] = False
check("discover_recovers", wait_for(lambda: threads.st["discover"]["consecutive_errors"] == 0, 5),
      threads.report()["discover"])
steps = sorted(re.search(r' step="(\w+)"', ln).group(1) for ln in log.events("discover_error"))
# one line per failing step: the answer step's first lines went to the full disk and the next one landed at once
check("discover_errors_rate_limited", steps == ["answer", "round"], "logged=%s" % steps)

# --- status: a health record it cannot format, and a full log
gw.nodes["jb"]["health"] = {"key": "jb"}  # no n_sandboxes
threads.start("status", gw.status_loop, period=gw.STATUS_SEC)
check("status_error_recorded", wait_for(lambda: threads.st["status"]["errors"] >= 2, 5), threads.report()["status"])
log.full = True
time.sleep(0.05)
log.full = False
gw.nodes["jb"]["health"] = health("jb")
check("status_recovers", wait_for(lambda: threads.st["status"]["consecutive_errors"] == 0 and
                                  len(log.events("status")) > 0, 5), threads.report()["status"])
check("status_alive", threads.report()["status"]["alive"] and threads.st["status"]["restarts"] == 0)


# --- admission: a raising pass, then a create thread that cannot start
class AdmGW:
    threads = gateway.THREADS

    def __init__(self):
        self.fit_fail, self.created = 0, []

    def log(self, msg, **kv):
        gateway.LOG(msg, **kv)

    def live(self):
        return {"ja": {"health": health("ja"), "at": time.time()}}

    def fits_now(self, spec):
        if self.fit_fail:
            self.fit_fail -= 1
            raise RuntimeError("injected dispatch failure")
        return True

    def create(self, body):
        self.created.append(json.loads(body))
        return 200, "application/json", json.dumps({"id": "ja-1"}).encode()


agw = AdmGW()
agw.fit_fail = 3
adm = admission.Admission(agw, 1.0, 30)
e = adm.submit({"image": "x"})
check("admission_pass_error_recorded", wait_for(lambda: threads.st["admission"]["errors"] >= 3, 5),
      threads.report()["admission"])
check("admission_admits_after", wait_for(lambda: e.state == "done", 5), e.state)

real_thread = admission.threading.Thread
starts = {"n": 0}


class NoStartThread(real_thread):
    """threading.Thread whose first start() of a create thread fails (threading is shared: other threads start
    normally)."""
    def start(self):
        if getattr(self, "_target", None) == adm._create:
            starts["n"] += 1
            if starts["n"] == 1:
                raise RuntimeError("can't start new thread")
        real_thread.start(self)


admission.threading.Thread = NoStartThread
e2 = adm.submit({"image": "y"})
check("admission_requeued_on_thread_fail", wait_for(lambda: starts["n"] >= 1, 5) and
      wait_for(lambda: e2.state == "done", 8) and starts["n"] == 2, (e2.state, starts))
admission.threading.Thread = real_thread
st = threads.report()["admission"]
check("admission_alive", st["alive"] and st["restarts"] == 0, st)
check("admission_running_count", adm.running == 2, adm.running)

# --- a thread that raises out of its function is restarted; an old last iteration reports stale
runs = {"n": 0}


def boom():
    runs["n"] += 1
    if runs["n"] == 1:
        raise RuntimeError("injected")
    while True:
        threads.done("boom")
        time.sleep(0.01)


threads.start("boom", boom, period=0.01)
check("died_thread_restarted", wait_for(lambda: runs["n"] == 2, 5) and threads.st["boom"]["restarts"] == 1,
      threads.report()["boom"])
check("thread_died_logged", any("\"boom\"" in ln for ln in log.events("thread_died")))
stuck = threading.Event()
threads.start("stuck", stuck.wait, period=10)
threads.st["stuck"]["last_loop"] = time.time() - 200
rep = threads.report()
check("stuck_thread_stale", rep["stuck"]["stale"] and rep["stuck"]["alive"], rep["stuck"])

# --- GET /v1/health carries the thread report
gateway.GW = gw
srv = gateway.ThreadingServer(("127.0.0.1", 0), gateway.Handler)
threading.Thread(target=srv.serve_forever, daemon=True).start()
req = urllib.request.Request("http://127.0.0.1:%d/v1/health" % srv.server_address[1],
                             headers={"Authorization": "Bearer t"})
h = json.load(urllib.request.urlopen(req, timeout=10))
check("health_reports_threads", {"discover", "status", "admission"} <= set(h.get("threads") or {}) and
      {"alive", "last_loop_age_secs", "last_ok_age_secs", "errors", "restarts", "stale"} <= set(h["threads"]["discover"]),
      sorted(h.get("threads") or {}))
srv.shutdown()

print("%d failed" % len(fails))
sys.exit(1 if fails else 0)
