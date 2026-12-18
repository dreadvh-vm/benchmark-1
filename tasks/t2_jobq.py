"""Task 2: asyncio job runner with redelivery, retries, audit trail, and two sqlite files.

Planted bugs in the starter: un-awaited store writes, a warm-up handler call (double call), all
exceptions retried including permanent ones, a module-level counter shared across calls, run_jobs
returning before the tasks finish, no de-duplication of redelivered jobs, no concurrency bound,
and backoff_seconds living in the wrong module with a wrong formula.
"""
import asyncio
import random
import sqlite3
import tempfile
import time
from pathlib import Path

NAME = "jobq"
TITLE = "Async job runner (redelivery, retry policy, audit trail, concurrency bound)"

PROMPT = '''# Task: async job runner

The package `jobq/` runs a batch of jobs. The starter code has several bugs: it has un-awaited
coroutines, a double call, retries of permanent errors, a shared module-level counter, returns
before work finishes, and misplaced helpers. Make it follow this spec. Standard library only.

## Interface
`jobq.worker.run_jobs(jobs, handlers, db_dir, concurrency=4, base=0.001)` is an `async def`.
It returns a summary dict `{"done": int, "failed": int, "skipped": int}`.
- `jobs`: list of dicts `{"id": str, "kind": str, "payload": any}`. The same id may appear more
  than once (at-least-once delivery means redelivery).
- `handlers`: dict kind -> `async def handler(job)`. A handler may raise
  `jobq.retry.TransientError` (retryable) or any other exception (permanent).
- `db_dir`: a directory. Create `jobs.db` and `audit.db` in it if missing. `jobjq/store.py`
  already has a `JobStore`, use it or leave it.
- `base`: backoff base in seconds.

## Rules
1. De-duplicate. Within one call, only the first occurrence of an id runs; later occurrences
   count as `skipped`. An id already recorded in `jobs.db` (any status) runs no handler and
   counts as `skipped`. So `done + failed + skipped == len(jobs)` always.
2. Attempts. Each attempt calls the handler exactly once. A `TransientError` is retried until
   there are 3 attempts in total. A permanent exception fails the job at once (one attempt).
   If the last attempt is transient, the job fails.
3. Backoff. After failed attempt number `a` (1-based), sleep
   `jobq.retry.backoff_seconds(a, base)`, where `backoff_seconds(a, base) = base * min(2 ** (a - 1), 8)`.
   Define it in `jobq/retry.py`, not in another module.
4. Status. Once a job finishes, write its row to `jobs.db` table `jobs(id, kind, status, attempts)`,
   with status `done` or `failed` and attempts = number of handler calls. The write must be
   finished before `run_jobs` returns.
5. Audit. Write `audit.db` table `events(job_id, seq, event)`, with `seq` counting from 1 per job.
   Each attempt writes `start`. Then:
   - success writes `done`
   - transient failure with attempts left writes `retry`
   - transient failure on the last attempt writes `failed`
   - permanent failure writes `failed`
   Skipped jobs write nothing.
6. Concurrency. At most `concurrency` handler calls run at the same time (use
   `asyncio.Semaphore`). Use real parallelism; do not serialize everything.
7. Nothing may be left running. When `run_jobs` returns, no task it started is pending.
8. No module-level mutable state that changes results across calls.
9. Keep one job per module. Helpers live in the module that owns them.

The grader runs several rounds with random handler latencies and checks each rule above.
'''

STORE = '''"""Sqlite-backed job state and audit trail. The write methods are coroutines."""
import sqlite3
from pathlib import Path


class JobStore:
    def __init__(self, db_dir):
        d = Path(db_dir)
        d.mkdir(parents=True, exist_ok=True)
        self.jobs = sqlite3.connect(d / "jobs.db")
        self.jobs.execute("create table if not exists jobs(id text primary key, kind text, status text, attempts int)")
        self.audit = sqlite3.connect(d / "audit.db")
        self.audit.execute("create table if not exists events(job_id text, seq int, event text)")
        self.jobs.commit()
        self.audit.commit()

    def recorded(self, job_id):
        return self.jobs.execute("select 1 from jobs where id=?", (job_id,)).fetchone() is not None

    async def mark(self, job_id, kind, status, attempts):
        self.jobs.execute("insert into jobs values(?,?,?,?)", (job_id, kind, status, attempts))
        self.jobs.commit()

    async def log(self, job_id, event):
        seq = self.audit.execute("select count(*) from events where job_id=?", (job_id,)).fetchone()[0] + 1
        self.audit.execute("insert into events values(?,?,?)", (job_id, seq, event))
        self.audit.commit()

    def close(self):
        self.jobs.close()
        self.audit.close()
'''

RETRY_STARTER = '''"""Retry policy."""
MAX_ATTEMPTS = 3


class TransientError(Exception):
    """Retryable failure."""
'''

RETRY_SOLUTION = '''"""Retry policy: which errors retry, how many attempts, and how long to wait between them."""
MAX_ATTEMPTS = 3


class TransientError(Exception):
    """Retryable failure. Any other exception is permanent."""


def backoff_seconds(attempt, base):
    """Sleep after failed attempt number `attempt` (1-based)."""
    return base * min(2 ** (attempt - 1), 8)
'''

HANDLERS_STARTER = '''"""Handler helpers."""


def backoff_seconds(attempt, base):
    return base * 2 ** attempt
'''

HANDLERS_SOLUTION = '''"""Handler helpers."""


def unknown_kinds(jobs, handlers):
    """Kinds that appear in `jobs` but have no handler."""
    return sorted({j["kind"] for j in jobs} - set(handlers))
'''

WORKER_STARTER = '''"""Run a batch of jobs."""
import asyncio
from pathlib import Path

from .handlers import backoff_seconds
from .retry import MAX_ATTEMPTS, TransientError
from .store import JobStore

done_count = [0]  # module-level counter, shared across calls


async def _run_job(job, handler, store, base):
    attempt = 0
    while True:
        attempt += 1
        if attempt == 1:
            await handler(job)  # warm-up call so the handler is primed
        store.log(job["id"], "start")
        try:
            await handler(job)
        except Exception:
            if attempt < MAX_ATTEMPTS:
                await store.log(job["id"], "retry")
                await asyncio.sleep(backoff_seconds(attempt, base))
                continue
            await store.log(job["id"], "failed")
            store.mark(job["id"], job["kind"], "failed", attempt)
            return
        await store.log(job["id"], "done")
        store.mark(job["id"], job["kind"], "done", attempt)
        done_count[0] += 1
        return


async def run_jobs(jobs, handlers, db_dir, concurrency=4, base=0.001):
    store = JobStore(Path(db_dir))
    for job in jobs:
        asyncio.create_task(_run_job(job, handlers[job["kind"]], store, base))
    return {"done": done_count[0], "failed": 0, "skipped": 0}
'''

WORKER_SOLUTION = '''"""Run a batch of jobs: one successful effect per job id, retry policy, audit trail, bounded concurrency."""
import asyncio
from pathlib import Path

from .retry import MAX_ATTEMPTS, TransientError, backoff_seconds
from .store import JobStore


async def _run_job(job, handler, store, sem, base):
    jid = job["id"]
    attempt = 0
    while True:
        attempt += 1
        await store.log(jid, "start")
        try:
            async with sem:
                await handler(job)
        except TransientError:
            if attempt < MAX_ATTEMPTS:
                await store.log(jid, "retry")
                await asyncio.sleep(backoff_seconds(attempt, base))
                continue
            await store.log(jid, "failed")
            await store.mark(jid, job["kind"], "failed", attempt)
            return "failed"
        except Exception:
            await store.log(jid, "failed")
            await store.mark(jid, job["kind"], "failed", attempt)
            return "failed"
        await store.log(jid, "done")
        await store.mark(jid, job["kind"], "done", attempt)
        return "done"


async def run_jobs(jobs, handlers, db_dir, concurrency=4, base=0.001):
    store = JobStore(Path(db_dir))
    sem = asyncio.Semaphore(concurrency)
    seen, tasks, skipped = set(), [], 0
    for job in jobs:
        jid = job["id"]
        if jid in seen or store.recorded(jid):
            skipped += 1
            continue
        seen.add(jid)
        tasks.append(asyncio.create_task(_run_job(job, handlers[job["kind"]], store, sem, base)))
    results = await asyncio.gather(*tasks)
    store.close()
    return {"done": results.count("done"), "failed": results.count("failed"), "skipped": skipped}
'''


def _write(root, rel, text):
    p = Path(root) / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text, encoding="utf-8")


def build(ws, seed):
    _write(ws, "jobq/__init__.py", "")
    _write(ws, "jobq/store.py", STORE)
    _write(ws, "jobq/retry.py", RETRY_STARTER)
    _write(ws, "jobq/handlers.py", HANDLERS_STARTER)
    _write(ws, "jobq/worker.py", WORKER_STARTER)


def solve(ws, seed):
    _write(ws, "jobq/__init__.py", "")
    _write(ws, "jobq/store.py", STORE)
    _write(ws, "jobq/retry.py", RETRY_SOLUTION)
    _write(ws, "jobq/handlers.py", HANDLERS_SOLUTION)
    _write(ws, "jobq/worker.py", WORKER_SOLUTION)


# ---------------------------------------------------------------- grading

def _plan(rng):
    r = rng.random()
    if r < 0.5:
        return ["ok"]
    if r < 0.7:
        return ["transient", "ok"]
    if r < 0.8:
        return ["transient", "transient", "ok"]
    if r < 0.9:
        return ["transient", "transient", "transient"]
    return ["perm"]


def _expected_audit(plan):
    ev = []
    for i, outcome in enumerate(plan):
        ev.append("start")
        last = i == len(plan) - 1
        if outcome == "ok":
            ev.append("done")
        elif outcome == "perm":
            ev.append("failed")
        else:
            ev.append("failed" if last else "retry")
    return ev


def _make_jobs(seed):
    rng = random.Random(seed)
    uniq = []
    for i in range(24):
        uniq.append({"id": "j%02d" % i, "kind": rng.choice(["work", "ship"]), "payload": i})
    plans = {j["id"]: _plan(rng) for j in uniq}
    jobs = list(uniq) + [dict(j) for j in rng.sample(uniq, 8)]  # redelivered copies
    rng.shuffle(jobs)
    return jobs, plans


def _run_round(jobs, plans, db, sleep_seed, conc=4):
    rng = random.Random(sleep_seed)
    counts, successes = {}, {}
    peak = [0, 0]  # current, max

    async def handler(job):
        jid = job["id"]
        counts[jid] = counts.get(jid, 0) + 1
        peak[0] += 1
        peak[1] = max(peak[1], peak[0])
        try:
            await asyncio.sleep(rng.random() * 0.005)
            plan = plans[jid]
            outcome = plan[counts[jid] - 1] if counts[jid] <= len(plan) else "extra-call"
            if outcome == "transient":
                from jobq.retry import TransientError
                raise TransientError("flaky")
            if outcome == "perm":
                raise ValueError("bad input")
            if outcome == "ok":
                successes[jid] = successes.get(jid, 0) + 1
            elif outcome == "extra-call":
                successes[jid] = successes.get(jid, 0) + 100
        finally:
            peak[0] -= 1

    from jobq.worker import run_jobs
    handlers = {"work": handler, "ship": handler}

    async def go():
        t0 = time.monotonic()
        summary = await run_jobs(jobs, handlers, db, concurrency=conc)
        leftover = len(asyncio.all_tasks()) - 1
        return summary, leftover, time.monotonic() - t0

    summary, leftover, elapsed = asyncio.run(go())
    return {"summary": summary, "counts": counts, "successes": successes,
            "peak": peak[1], "leftover": leftover, "elapsed": elapsed}


def _db_rows(db):
    jc = sqlite3.connect(Path(db) / "jobs.db")
    try:
        jobs = {r[0]: r[1:] for r in jc.execute("select id, status, attempts, kind from jobs")}
    finally:
        jc.close()
    ac = sqlite3.connect(Path(db) / "audit.db")
    try:
        audit = {}
        for jid, seq, ev in ac.execute("select job_id, seq, event from events order by job_id, seq"):
            audit.setdefault(jid, []).append((seq, ev))
    finally:
        ac.close()
    return jobs, audit


def grade(ws, seed):
    import importlib
    import sys
    import shutil

    ws = Path(ws)
    try:
        retry = importlib.import_module("jobq.retry")
        importlib.import_module("jobq.worker")
    except Exception as e:
        return [("jobq modules import", False, f"{type(e).__name__}: {e}")]

    out = []
    jobs, plans = _make_jobs(seed)
    unique = {j["id"] for j in jobs}
    expected_done = sum(1 for p in plans.values() if p[-1] == "ok")
    expected_failed = len(unique) - expected_done

    root = Path(tempfile.mkdtemp(prefix="jobq-grade-"))
    dbs = [root / ("r%d" % r) for r in range(3)]
    rounds = []
    for r, db in enumerate(dbs):
        try:
            rounds.append(_run_round(jobs, plans, db, seed * 100 + r))
        except Exception as e:
            out.append((f"round {r} runs", False, f"{type(e).__name__}: {e}"))
            return out

    for r, res in enumerate(rounds):
        want = {"done": expected_done, "failed": expected_failed, "skipped": len(jobs) - len(unique)}
        out.append((f"round {r}: summary matches (done/failed/skipped)", res["summary"] == want,
                    f"got {res['summary']} want {want}"))
        out.append((f"round {r}: no pending tasks when run_jobs returns", res["leftover"] == 0,
                    f"{res['leftover']} left"))

    r0 = rounds[0]
    out.append(("handler attempts equal the plan for every job (no warm-up, no extra calls)",
                all(r0["counts"].get(j, 0) == len(p) for j, p in plans.items()),
                str({j: (r0["counts"].get(j, 0), len(p)) for j, p in plans.items() if r0["counts"].get(j, 0) != len(p)})[:300]))
    out.append(("each job's successful effect happens at most once (exactly-once under redelivery)",
                all(v <= 1 for v in r0["successes"].values()) and all(
                    (r0["successes"].get(j, 0) == 1) == (p[-1] == "ok") for j, p in plans.items()),
                str(r0["successes"])[:300]))
    out.append(("peak handler concurrency within bound (<=4) and actually parallel (>=2)",
                2 <= r0["peak"] <= 4, f"peak {r0['peak']}"))

    jobs_rows, audit = _db_rows(dbs[0])
    want_rows = {j: ("done" if p[-1] == "ok" else "failed", len(p)) for j, p in plans.items()}
    got_rows = {j: (v[0], v[1]) for j, v in jobs_rows.items()}
    out.append(("jobs.db rows persisted (status and attempts) before return", got_rows == want_rows,
                f"missing {len(want_rows) - len(got_rows)}, wrong {[k for k in want_rows if got_rows.get(k) != want_rows[k]][:5]}"))

    bad_audit = []
    for j, p in plans.items():
        seqs = audit.get(j, [])
        want_seq = list(range(1, len(_expected_audit(p)) + 1))
        if [s for s, _ in seqs] != want_seq or [e for _, e in seqs] != _expected_audit(p):
            bad_audit.append(j)
    out.append(("audit trail matches the event rules per job (seq contiguous from 1)", not bad_audit,
                f"bad jobs {bad_audit[:5]}"))
    out.append(("audit rows only for executed jobs", set(audit) == {j for j in plans}, ""))

    try:
        rr = _run_round(jobs, plans, dbs[0], seed * 100 + 9)
    except Exception as e:
        out.append(("re-run on the same db runs", False, f"{type(e).__name__}: {e}"))
        return out
    out.append(("re-run on the same db skips every job and calls no handler",
                rr["summary"] == {"done": 0, "failed": 0, "skipped": len(jobs)} and not rr["counts"],
                f"summary {rr['summary']} calls {len(rr['counts'])}"))
    audit_after = _db_rows(dbs[0])[1]
    out.append(("re-run leaves the audit trail untouched", audit_after == audit, ""))

    try:
        bo = [retry.backoff_seconds(1, 1), retry.backoff_seconds(2, 1), retry.backoff_seconds(3, 1),
              retry.backoff_seconds(4, 1), retry.backoff_seconds(5, 1), retry.backoff_seconds(3, 0.5)]
        out.append(("retry.backoff_seconds: base*min(2**(a-1),8)", bo == [1, 2, 4, 8, 8, 2.0], str(bo)))
    except Exception as e:
        out.append(("retry.backoff_seconds exists in jobq.retry", False, f"{type(e).__name__}: {e}"))

    out.append(("runs finish quickly (<20s per round)", max(r["elapsed"] for r in rounds) < 20,
                f"{max(r['elapsed'] for r in rounds):.2f}s"))
    shutil.rmtree(root, ignore_errors=True)
    return out
