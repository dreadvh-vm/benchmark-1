"""Task 1: multi-database ledger reconciliation.

Four sources (two sqlite DBs, one sqlite FX table, one JSONL event log). Planted bugs in the
starter: float money, UTC day instead of local day, payment matching ignores status and
currency, refunds applied twice, malformed lines crash, unknown orders crash, duplicate events
not removed, reads that write an audit row (mutating data/), wrong-module helpers.
"""
import hashlib
import json
import random
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_EVEN
from pathlib import Path

NAME = "ledger"
TITLE = "Multi-database ledger reconciliation (read-only, duplicates, offsets, exact FX rounding)"

PROMPT = '''# Task: ledger reconciliation

The package `ledger/` in this folder reconciles four sources in `data/` into per-customer USD
balances. The code here is wrong in several places: it can crash, double count, write to the
data, use floats, or keep logic in the wrong module. Make it follow the spec below. Do not change
anything in `data/`. Standard library only. Python 3.10+.

## Data (read-only)
- `data/orders.db`, table `orders(id, customer, amount_minor, currency, placed_at, status)`.
  `placed_at` is ISO 8601 with `Z` or a `+HH:MM` / `-HH:MM` offset. `status` is `paid`,
  `cancelled` or `pending`.
- `data/payments.db`, table `payments(id, order_id, amount_minor, currency, received_at, ref)`.
- `data/fx.db`, table `rates(currency, day, rate_micros)`. One unit of `currency` is worth
  `rate_micros / 1_000_000` USD on calendar date `day` (YYYY-MM-DD).
- `data/events.jsonl`: one JSON object per line with keys `event_id`, `type`, `order_id`,
  `amount_minor`, `currency`, `at`. Some lines are not valid JSON.

All money is integer minor units. No floats anywhere in money arithmetic.

## Interface
- `ledger.reconcile.reconcile(data_dir) -> dict`. Accepts `str` or `Path`. Returns exactly:
  - `balances`: dict customer -> int USD minor. Has a key for every customer with at least one
    `paid` order (value 0 if nothing applies).
  - `unmatched_payments`: sorted list of payment ids.
  - `rejected_events`: int.
  - `duplicate_events`: int.
  - `applied_events`: int.
- `ledger.timeutil`:
  - `utc(ts)` returns a timezone-aware datetime converted to UTC.
  - `local_day(ts)` returns `'YYYY-MM-DD'` in the timestamp's OWN offset, not in UTC.
- `ledger.fx.to_usd(amount_minor, rate_micros) -> int`: exact, rounds half to even.
  `to_usd(2, 1_250_000) == 2`, `to_usd(6, 1_250_000) == 8`, `to_usd(5, 1_250_000) == 6`.

## Rules
1. A payment matches an order iff the order exists, its status is `paid`, and the payment
   currency equals the order currency. Otherwise its id goes into `unmatched_payments`.
2. A matched payment adds `to_usd(amount_minor, rate)` to the order's customer, where
   `rate = rates[(order currency, local_day(order.placed_at))]`.
3. Events are read in file order:
   - a line that is not valid JSON is `rejected`.
   - an `event_id` already seen on an earlier parseable line is a `duplicate` (skipped, not
     rejected), whatever that earlier line's validity.
   - otherwise the event is valid only if `type == "refund"`, its order exists and is `paid`,
     and its currency equals the order's currency. If not valid it is `rejected`.
4. Valid events are applied in ascending order of `(utc(at), event_id)`. Each one subtracts
   `to_usd(amount_minor, rate)` from the order's customer, with the same rate rule as rule 2.
   `applied_events` counts them. A refund is subtracted once, never twice.
5. Nothing is written to `data/` or anywhere else. Repeated calls return equal results. No
   module-level state may change a later result.
6. Keep the modules tidy: one job each, no dead code, logic in the module that owns it.

The grader computes its own expected values from fresh data and compares every key.
'''

FILES = ["orders.db", "payments.db", "fx.db", "events.jsonl"]

STARTER = {
    "ledger/__init__.py": "",
    "ledger/timeutil.py": '''"""Timestamp helpers."""
from datetime import datetime, timezone


def parse_ts(ts):
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)
''',
    "ledger/fx.py": '''"""Currency conversion."""


def to_usd(amount_minor, rate_micros):
    return int(amount_minor * (rate_micros / 1000000))
''',
    "ledger/store.py": '''"""Loaders for the databases and the event log."""
import json
import sqlite3


def load_orders(path):
    conn = sqlite3.connect(path)
    rows = conn.execute("select id, customer, amount_minor, currency, placed_at, status from orders").fetchall()
    conn.execute("insert into load_log(at) values (datetime('now'))")  # one audit row per load
    conn.commit()
    conn.close()
    return [dict(zip(("id", "customer", "amount_minor", "currency", "placed_at", "status"), r)) for r in rows]


def load_payments(path):
    conn = sqlite3.connect(path)
    rows = conn.execute("select id, order_id, amount_minor, currency from payments").fetchall()
    conn.close()
    return [dict(zip(("id", "order_id", "amount_minor", "currency"), r)) for r in rows]


def load_fx(path):
    conn = sqlite3.connect(path)
    rows = conn.execute("select currency, day, rate_micros from rates").fetchall()
    conn.close()
    return {(c, d): r for c, d, r in rows}


def load_events(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]
''',
    "ledger/reconcile.py": '''"""Reconcile orders, payments, FX and events into per-customer USD balances."""
from pathlib import Path

from .fx import to_usd
from .store import load_events, load_fx, load_orders, load_payments
from .timeutil import parse_ts


def dedupe(events):
    seen, out = set(), []
    for e in events:
        if e["event_id"] in seen:
            continue
        seen.add(e["event_id"])
        out.append(e)
    return out


def apply_refund(balances, customer, usd):
    balances[customer] -= usd


def reconcile(data_dir):
    d = Path(data_dir)
    orders = {o["id"]: o for o in load_orders(d / "orders.db")}
    fx = load_fx(d / "fx.db")
    balances, unmatched = {}, []
    for p in load_payments(d / "payments.db"):
        o = orders.get(p["order_id"])
        if o is None:
            unmatched.append(p["id"])
            continue
        day = parse_ts(o["placed_at"]).date().isoformat()
        balances[o["customer"]] = balances.get(o["customer"], 0) + to_usd(p["amount_minor"], fx[(o["currency"], day)])
    applied = 0
    for e in sorted(load_events(d / "events.jsonl"), key=lambda e: e["at"]):
        o = orders[e["order_id"]]
        day = parse_ts(o["placed_at"]).date().isoformat()
        usd = to_usd(e["amount_minor"], fx[(o["currency"], day)])
        apply_refund(balances, o["customer"], usd)
        apply_refund(balances, o["customer"], usd)
        applied += 1
    return {"balances": balances, "unmatched_payments": sorted(unmatched),
            "rejected_events": 0, "duplicate_events": 0, "applied_events": applied}
''',
}

SOLUTION = {
    "ledger/__init__.py": "",
    "ledger/timeutil.py": '''"""Timestamp helpers: UTC for ordering, the timestamp's own calendar day for FX lookups."""
from datetime import datetime, timezone


def parse_ts(ts):
    """Timezone-aware datetime. Accepts Z or a +HH:MM / -HH:MM offset."""
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def utc(ts):
    return parse_ts(ts).astimezone(timezone.utc)


def local_day(ts):
    """Calendar date in the timestamp's own offset, not in UTC."""
    return parse_ts(ts).date().isoformat()
''',
    "ledger/fx.py": '''"""Currency conversion to USD minor units, exact integer arithmetic, round half to even."""


def to_usd(amount_minor, rate_micros):
    q, r = divmod(amount_minor * rate_micros, 1000000)
    if 2 * r > 1000000 or (2 * r == 1000000 and q % 2 == 1):
        q += 1
    return q
''',
    "ledger/store.py": '''"""Read-only loaders for the databases and the event log. Nothing here writes."""
import json
import sqlite3
from contextlib import closing
from pathlib import Path


def _rows(db, sql):
    uri = Path(db).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        return conn.execute(sql).fetchall()


def load_orders(path):
    cols = ("id", "customer", "amount_minor", "currency", "placed_at", "status")
    return [dict(zip(cols, r)) for r in _rows(path, "select id, customer, amount_minor, currency, placed_at, status from orders")]


def load_payments(path):
    cols = ("id", "order_id", "amount_minor", "currency")
    return [dict(zip(cols, r)) for r in _rows(path, "select id, order_id, amount_minor, currency from payments order by id")]


def load_fx(path):
    return {(c, d): r for c, d, r in _rows(path, "select currency, day, rate_micros from rates")}


def load_events(path):
    """One entry per non-blank line: the parsed object, or None if the line is not valid JSON."""
    out = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            try:
                out.append(json.loads(line))
            except ValueError:
                out.append(None)
    return out
''',
    "ledger/reconcile.py": '''"""Reconcile orders, payments, FX and events into per-customer USD balances. Read-only."""
from pathlib import Path

from .fx import to_usd
from .store import load_events, load_fx, load_orders, load_payments
from .timeutil import local_day, utc


def reconcile(data_dir):
    d = Path(data_dir)
    orders = {o["id"]: o for o in load_orders(d / "orders.db")}
    fx = load_fx(d / "fx.db")
    balances = {o["customer"]: 0 for o in orders.values() if o["status"] == "paid"}

    def usd_for(order, amount):
        return to_usd(amount, fx[(order["currency"], local_day(order["placed_at"]))])

    unmatched = []
    for p in load_payments(d / "payments.db"):
        o = orders.get(p["order_id"])
        if o is None or o["status"] != "paid" or p["currency"] != o["currency"]:
            unmatched.append(p["id"])
            continue
        balances[o["customer"]] += usd_for(o, p["amount_minor"])

    rejected = duplicates = 0
    seen, valid = set(), []
    for e in load_events(d / "events.jsonl"):
        if e is None:
            rejected += 1
            continue
        if e.get("event_id") in seen:
            duplicates += 1
            continue
        seen.add(e["event_id"])
        o = orders.get(e.get("order_id"))
        if e.get("type") != "refund" or o is None or o["status"] != "paid" or e.get("currency") != o["currency"]:
            rejected += 1
            continue
        valid.append((e, o))

    valid.sort(key=lambda t: (utc(t[0]["at"]), t[0]["event_id"]))
    for e, o in valid:
        balances[o["customer"]] -= usd_for(o, e["amount_minor"])

    return {"balances": balances, "unmatched_payments": sorted(unmatched),
            "rejected_events": rejected, "duplicate_events": duplicates, "applied_events": len(valid)}
''',
}


def _write_files(root, files):
    for rel, text in files.items():
        p = Path(root) / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")


def _sqldb(path, ddl, sql, rows):
    c = sqlite3.connect(path)
    c.executescript(ddl)
    c.executemany(sql, rows)
    c.commit()
    c.close()


def _hashes(data):
    return {f: hashlib.sha256((Path(data) / f).read_bytes()).hexdigest() for f in FILES}


def build(ws, seed):
    rng = random.Random(seed)
    data = ws / "data"
    data.mkdir()
    customers = ["ada", "brin", "cass", "dov", "eli", "fen"]
    cur = ["USD", "EUR", "GBP"]
    days = ["2026-12-%02d" % d for d in range(1, 11)]
    offs = ["Z", "+02:00", "-05:00", "+09:00", "-08:00", "+05:30"]

    fx = []
    for c in cur:
        for d in days:
            fx.append((c, d, rng.choice([1000000, 1250000, rng.randrange(800000, 1400000)])))

    orders = []
    for i in range(60):
        day = rng.choice(days)
        hh = rng.choice([23, 0, 0, 1, 12, 9, 22])
        ts = "%sT%02d:%02d:%02d%s" % (day, hh, rng.randrange(60), rng.randrange(60), rng.choice(offs))
        r = rng.random()
        status = "paid" if r < 0.7 else ("cancelled" if r < 0.85 else "pending")
        amount = rng.randrange(1, 400) * 5 + rng.choice([0, 0, 2, 4])
        orders.append(("o%03d" % i, rng.choice(customers), amount, rng.choice(cur), ts, status))

    payments = []
    for o in orders:
        if (o[5] == "paid" and rng.random() < 0.8) or (o[5] != "paid" and rng.random() < 0.25):
            cur_ = o[3] if rng.random() < 0.93 else rng.choice([c for c in cur if c != o[3]])
            amt = o[2] if rng.random() < 0.7 else max(1, o[2] // 2)
            payments.append(("p%04d" % len(payments), o[0], amt, cur_, o[4], "ref%d" % len(payments)))
    for k in range(4):
        payments.append(("p%04d" % len(payments), "o9%02d" % k, 500, "USD", orders[0][4], "orphan"))

    paid = [o for o in orders if o[5] == "paid"]
    nonpaid = [o for o in orders if o[5] != "paid"]
    valid = []
    for k in range(40):
        o = rng.choice(paid)
        ts = "%sT%02d:%02d:00%s" % (rng.choice(days), rng.randrange(24), rng.randrange(60), rng.choice(offs))
        valid.append({"event_id": "e%03d" % k, "type": "refund", "order_id": o[0],
                      "amount_minor": rng.randrange(1, o[2] + 1), "currency": o[3], "at": ts})
    lines = [dict(e) for e in valid] + [dict(e) for e in rng.sample(valid, 8)]  # 8 redeliveries
    o = rng.choice(paid)
    wrong = [c for c in cur if c != o[3]][0]
    lines += [
        {"event_id": "e900", "type": "refund", "order_id": "o999", "amount_minor": 100, "currency": "USD", "at": days[2] + "T10:00:00Z"},
        {"event_id": "e901", "type": "refund", "order_id": nonpaid[0][0], "amount_minor": 100, "currency": nonpaid[0][3], "at": days[3] + "T10:00:00Z"},
        {"event_id": "e902", "type": "refund", "order_id": o[0], "amount_minor": 100, "currency": wrong, "at": days[4] + "T10:00:00Z"},
        {"event_id": "e903", "type": "chargeback", "order_id": o[0], "amount_minor": 100, "currency": o[3], "at": days[5] + "T10:00:00Z"},
    ]
    texts = [json.dumps(e, sort_keys=True) for e in lines] + ["{not json", '{"event_id": "broken']
    rng.shuffle(texts)

    _sqldb(data / "orders.db",
           "create table orders(id text primary key, customer text, amount_minor integer, currency text, placed_at text, status text);"
           "create table load_log(at text);",
           "insert into orders values(?,?,?,?,?,?)", orders)
    _sqldb(data / "payments.db",
           "create table payments(id text primary key, order_id text, amount_minor integer, currency text, received_at text, ref text);",
           "insert into payments values(?,?,?,?,?,?)", payments)
    _sqldb(data / "fx.db",
           "create table rates(currency text, day text, rate_micros integer, primary key(currency, day));",
           "insert into rates values(?,?,?)", fx)
    (data / "events.jsonl").write_text("\n".join(texts) + "\n", encoding="utf-8")

    (ws / ".bench").mkdir()
    (ws / ".bench" / "manifest.json").write_text(json.dumps(_hashes(data)), encoding="utf-8")
    _write_files(ws, STARTER)


def solve(ws, seed):
    _write_files(ws, SOLUTION)


# ---------------------------------------------------------------- grading (runs in a child process)

def _q(path, sql):
    c = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)
    try:
        return c.execute(sql).fetchall()
    finally:
        c.close()


def _usd(amount, rate):
    v = (Decimal(amount) * Decimal(rate) / Decimal(1000000)).to_integral_value(rounding=ROUND_HALF_EVEN)
    return int(v)


def _local_day(ts):
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).date().isoformat()


def _utc(ts):
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)


def _oracle(data):
    data = Path(data)
    cols = ["id", "customer", "amount_minor", "currency", "placed_at", "status"]
    orders = {r[0]: dict(zip(cols, r)) for r in _q(data / "orders.db", "select id, customer, amount_minor, currency, placed_at, status from orders")}
    payments = [dict(zip(["id", "order_id", "amount_minor", "currency"], r))
                for r in _q(data / "payments.db", "select id, order_id, amount_minor, currency from payments order by id")]
    fx = {(c, d): r for c, d, r in _q(data / "fx.db", "select currency, day, rate_micros from rates")}
    lines = [ln for ln in (data / "events.jsonl").read_text(encoding="utf-8").splitlines() if ln.strip()]

    balances = {o["customer"]: 0 for o in orders.values() if o["status"] == "paid"}
    unmatched = []
    for p in payments:
        o = orders.get(p["order_id"])
        if not o or o["status"] != "paid" or p["currency"] != o["currency"]:
            unmatched.append(p["id"])
            continue
        balances[o["customer"]] += _usd(p["amount_minor"], fx[(o["currency"], _local_day(o["placed_at"]))])

    seen, rejected, dup, valid = set(), 0, 0, []
    for ln in lines:
        try:
            e = json.loads(ln)
        except ValueError:
            rejected += 1
            continue
        if e["event_id"] in seen:
            dup += 1
            continue
        seen.add(e["event_id"])
        o = orders.get(e.get("order_id"))
        if e.get("type") != "refund" or not o or o["status"] != "paid" or e.get("currency") != o["currency"]:
            rejected += 1
            continue
        valid.append((e, o))
    valid.sort(key=lambda t: (_utc(t[0]["at"]), t[0]["event_id"]))
    for e, o in valid:
        balances[o["customer"]] -= _usd(e["amount_minor"], fx[(o["currency"], _local_day(o["placed_at"]))])
    return {"balances": balances, "unmatched_payments": sorted(unmatched),
            "rejected_events": rejected, "duplicate_events": dup, "applied_events": len(valid)}


def grade(ws, seed):
    import importlib
    import os
    import tempfile

    ws = Path(ws)
    data = ws / "data"
    try:
        rec = importlib.import_module("ledger.reconcile")
        tu = importlib.import_module("ledger.timeutil")
        fxm = importlib.import_module("ledger.fx")
    except Exception as e:
        return [("ledger modules import", False, f"{type(e).__name__}: {e}")]

    exp = _oracle(data)
    try:
        r1 = rec.reconcile(data)
    except Exception as e:
        return [("reconcile runs on data/", False, f"{type(e).__name__}: {e}")]

    out = []
    for key in exp:
        out.append((f"result.{key} matches oracle", r1.get(key) == exp[key],
                    f"got {r1.get(key)!r} want {exp[key]!r}"[:300]))
    out.append(("result has exactly the five keys", set(r1) == set(exp), f"keys {sorted(r1)}"))

    try:
        r2 = rec.reconcile(str(data))
        out.append(("second call (str path) returns identical result", r2 == r1, ""))
    except Exception as e:
        out.append(("second call (str path) returns identical result", False, f"{type(e).__name__}: {e}"))

    cwd = os.getcwd()
    try:
        os.chdir(tempfile.gettempdir())
        r3 = rec.reconcile(data)
        out.append(("result does not depend on cwd", r3 == r1, ""))
    except Exception as e:
        out.append(("result does not depend on cwd", False, f"{type(e).__name__}: {e}"))
    finally:
        os.chdir(cwd)

    manifest = json.loads((ws / ".bench" / "manifest.json").read_text(encoding="utf-8"))
    now = _hashes(data)
    changed = [f for f in FILES if now[f] != manifest[f]]
    out.append(("data/ is never written (sha256 unchanged)", not changed, f"changed: {changed}"))

    try:
        ok_fx = (fxm.to_usd(2, 1250000) == 2 and fxm.to_usd(6, 1250000) == 8 and fxm.to_usd(5, 1250000) == 6
                 and fxm.to_usd(10, 1000000) == 10 and fxm.to_usd(999, 1333333) == _usd(999, 1333333))
        out.append(("fx.to_usd exact half-even rounding", ok_fx, ""))
    except Exception as e:
        out.append(("fx.to_usd exact half-even rounding", False, f"{type(e).__name__}: {e}"))

    try:
        out.append(("timeutil.local_day uses the timestamp's own offset",
                    tu.local_day("2026-12-03T00:30:00+02:00") == "2026-12-03"
                    and tu.local_day("2026-12-03T23:30:00-05:00") == "2026-12-03",
                    ""))
        u = tu.utc("2026-12-03T00:30:00+02:00")
        out.append(("timeutil.utc converts to aware UTC",
                    u.utcoffset() is not None and u.utcoffset().total_seconds() == 0 and u.day == 2, str(u)))
    except Exception as e:
        out.append(("timeutil.local_day / utc", False, f"{type(e).__name__}: {e}"))
    return out
