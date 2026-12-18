"""Task 3: two-database inventory sync with all-or-nothing writes, double-call and cache traps.

Planted bugs in the starter: discount applied twice (validation pass plus apply pass), each change
committed to each DB as it goes (no atomicity, a trigger failure leaves the catalog changed),
raw SKUs used without normalization, a module-level price cache keyed without the tax rate,
and normalize_sku living in reports.py instead of models.py.
"""
import shutil
import sqlite3
import tempfile
from pathlib import Path

NAME = "invsync"
TITLE = "Two-DB inventory sync (all-or-nothing, single discount, pure pricing)"

PROMPT = '''# Task: inventory sync across two databases

The package `invsync/` applies batches of inventory changes to two sqlite files:
`catalog.db` (table `products(sku, name, price_cents)`) and `warehouse.db` (table
`stock(sku, qty)` and table `applied_changes(change_id)`). The starter code has bugs: a
discount is applied twice, writes are not atomic across the two databases, SKUs are not
normalized, the pricing cache is keyed wrongly, and a helper is in the wrong module. Standard
library only. Make it follow this spec.

## Interface
`invsync.sync.sync(catalog_path, warehouse_path, changes, tax_bp=0) -> dict`
- `changes`: list of dicts with keys `change_id` (str), `sku` (str), and optional `qty_delta`
  (int, default 0), `price_cents` (int), `discount_pct` (int 0..100).
- Returns `{"applied": int, "skipped": int, "gross": {sku: int}}`. `gross` covers every SKU
  that was touched by an applied change, as `price_with_tax(final_price_cents, tax_bp)`.
- `invsync.pricing`:
  - `apply_discount(cents, pct) == cents * (100 - pct) // 100` (floor).
  - `price_with_tax(cents, tax_bp) == cents + (cents * tax_bp + 5000) // 10000` (half up,
    basis points). It must be pure: no cache, no state between calls.
- `invsync.models.normalize_sku(sku)` is exported from `models` (trim, then uppercase).
  Keep it importable from `models`; other modules may import it from there.
- `invsync.models.InvalidChange` is an exception class.

## Rules
1. Skip a change whose `change_id` is already in `applied_changes` (count as `skipped`; it is
   not validated and writes nothing). Duplicate `change_id`s inside one batch: the first
   applies, later ones are skipped.
2. For each applied change, in order, state is as if the earlier changes were already applied:
   - normalize the SKU. The SKU must exist in `products` and `stock`, else `InvalidChange`.
   - if `price_cents` is given, the price becomes that value.
   - if `discount_pct` is given, the price becomes `apply_discount(price, pct)` ONCE, after
     any `price_cents`. A pct outside 0..100 is `InvalidChange`.
   - `qty` becomes `qty + qty_delta`. A result below 0 is `InvalidChange`.
   - insert `change_id` into `applied_changes`.
3. Atomic. Validate the whole batch before writing. If any change is invalid, raise
   `InvalidChange` and leave BOTH databases exactly as they were.
4. Also atomic against write failures. If any write fails (for example a trigger raises in
   `warehouse.db`), roll back BOTH databases and re-raise. Neither database may keep part of the
   batch.
5. Do not leave database connections open, and do not leave locks held when `sync` returns.
6. Keep one job per module.

The grader runs scenarios on fresh copies of the data and compares full table contents.
'''

PRICING_STARTER = '''"""Money arithmetic in integer cents."""
_cache = {}


def apply_discount(cents, pct):
    return cents * (100 - pct) // 100


def price_with_tax(cents, tax_bp):
    # memoized: the first value computed for this price is reused for every later call
    if cents not in _cache:
        _cache[cents] = cents + (cents * tax_bp + 5000) // 10000
    return _cache[cents]
'''

PRICING_SOLUTION = '''"""Money arithmetic in integer cents. Pure functions, no state."""


def apply_discount(cents, pct):
    """Floor after a percentage discount."""
    return cents * (100 - pct) // 100


def price_with_tax(cents, tax_bp):
    """Tax in basis points, rounded half up."""
    return cents + (cents * tax_bp + 5000) // 10000
'''

MODELS_STARTER = '''"""Shared types."""


class InvalidChange(Exception):
    """A change in the batch cannot be applied."""
'''

MODELS_SOLUTION = '''"""Shared types and SKU rules."""


class InvalidChange(Exception):
    """A change in the batch cannot be applied. Nothing in the batch is written when this is raised."""


def normalize_sku(sku):
    """Trim surrounding whitespace and uppercase."""
    return sku.strip().upper()
'''

REPORTS_STARTER = '''"""Reporting helpers."""


def normalize_sku(sku):
    return sku.strip().upper()


def summary(result):
    return "applied=%d skipped=%d" % (result["applied"], result["skipped"])
'''

REPORTS_SOLUTION = '''"""Reporting helpers."""


def summary(result):
    return "applied=%d skipped=%d" % (result["applied"], result["skipped"])
'''

SYNC_STARTER = '''"""Apply a batch of inventory changes to catalog.db and warehouse.db."""
import sqlite3

from .models import InvalidChange
from .pricing import apply_discount, price_with_tax
from .reports import normalize_sku


def _discount(ch, prices, sku):
    if "discount_pct" in ch:
        prices[sku] = apply_discount(prices[sku], ch["discount_pct"])


def sync(catalog_path, warehouse_path, changes, tax_bp=0):
    cat = sqlite3.connect(catalog_path)
    wh = sqlite3.connect(warehouse_path)
    prices = dict(cat.execute("select sku, price_cents from products"))
    stock = dict(wh.execute("select sku, qty from stock"))
    done_ids = {r[0] for r in wh.execute("select change_id from applied_changes")}
    applied, skipped, gross = 0, 0, {}
    for i, ch in enumerate(changes):
        if ch["change_id"] in done_ids:
            skipped += 1
            continue
        sku = ch["sku"]
        if sku not in prices:
            raise InvalidChange("change %d: unknown sku %r" % (i, sku))
        if "discount_pct" in ch and not 0 <= ch["discount_pct"] <= 100:
            raise InvalidChange("change %d: bad discount" % i)
        if "price_cents" in ch:
            prices[sku] = ch["price_cents"]
        _discount(ch, prices, sku)  # validation pass
        qty = stock[sku] + ch.get("qty_delta", 0)
        if qty < 0:
            raise InvalidChange("change %d: negative stock" % i)
        _discount(ch, prices, sku)  # apply pass
        cat.execute("update products set price_cents=? where sku=?", (prices[sku], sku))
        cat.commit()
        wh.execute("update stock set qty=? where sku=?", (qty, sku))
        wh.execute("insert into applied_changes(change_id) values(?)", (ch["change_id"],))
        wh.commit()
        stock[sku] = qty
        gross[sku] = price_with_tax(prices[sku], tax_bp)
        applied += 1
    return {"applied": applied, "skipped": skipped, "gross": gross}
'''

SYNC_SOLUTION = '''"""Apply a batch of inventory changes to catalog.db and warehouse.db, all or nothing."""
import sqlite3

from .models import InvalidChange, normalize_sku
from .pricing import apply_discount, price_with_tax


def sync(catalog_path, warehouse_path, changes, tax_bp=0):
    cat = sqlite3.connect(catalog_path)
    wh = sqlite3.connect(warehouse_path)
    try:
        prices = dict(cat.execute("select sku, price_cents from products"))
        stock = dict(wh.execute("select sku, qty from stock"))
        done_ids = {r[0] for r in wh.execute("select change_id from applied_changes")}
        plan, touched, skipped = [], set(), 0
        for i, ch in enumerate(changes):
            if ch["change_id"] in done_ids:
                skipped += 1
                continue
            sku = normalize_sku(ch["sku"])
            if sku not in prices or sku not in stock:
                raise InvalidChange("change %d: unknown sku %r" % (i, sku))
            pct = ch.get("discount_pct", 0)
            if not 0 <= pct <= 100:
                raise InvalidChange("change %d: bad discount" % i)
            price = ch.get("price_cents", prices[sku])
            price = apply_discount(price, pct)
            qty = stock[sku] + ch.get("qty_delta", 0)
            if qty < 0:
                raise InvalidChange("change %d: negative stock" % i)
            prices[sku], stock[sku] = price, qty
            touched.add(sku)
            done_ids.add(ch["change_id"])
            plan.append((ch["change_id"], sku, price, qty))
        try:
            for cid, sku, price, qty in plan:
                cat.execute("update products set price_cents=? where sku=?", (price, sku))
                wh.execute("update stock set qty=? where sku=?", (qty, sku))
                wh.execute("insert into applied_changes(change_id) values(?)", (cid,))
            cat.commit()
            wh.commit()
        except Exception:
            cat.rollback()
            wh.rollback()
            raise
        gross = {sku: price_with_tax(prices[sku], tax_bp) for sku in touched}
        return {"applied": len(plan), "skipped": skipped, "gross": gross}
    finally:
        cat.close()
        wh.close()
'''

INIT = ""


def _write(root, rel, text):
    p = Path(root) / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text, encoding="utf-8")


def _files(solution):
    return {
        "invsync/__init__.py": INIT,
        "invsync/pricing.py": PRICING_SOLUTION if solution else PRICING_STARTER,
        "invsync/models.py": MODELS_SOLUTION if solution else MODELS_STARTER,
        "invsync/reports.py": REPORTS_SOLUTION if solution else REPORTS_STARTER,
        "invsync/sync.py": SYNC_SOLUTION if solution else SYNC_STARTER,
    }


def build(ws, seed):
    import random
    rng = random.Random(seed)
    data = ws / "data"
    data.mkdir()
    cat = sqlite3.connect(data / "catalog.db")
    cat.executescript("create table products(sku text primary key, name text, price_cents integer);")
    skus = ["SKU-%03d" % i for i in range(1, 13)] + ["LOCKED-1"]
    cat.executemany("insert into products values(?,?,?)",
                    [(s, "item " + s, rng.randrange(100, 20000)) for s in skus])
    cat.commit()
    cat.close()
    wh = sqlite3.connect(data / "warehouse.db")
    wh.executescript(
        "create table stock(sku text primary key, qty integer);"
        "create table applied_changes(change_id text primary key);"
        "create trigger lock_guard before update on stock when new.sku = 'LOCKED-1'"
        " begin select raise(abort, 'warehouse locked'); end;"
    )
    wh.executemany("insert into stock values(?,?)", [(s, rng.randrange(5, 50)) for s in skus])
    wh.commit()
    wh.close()
    for rel, text in _files(False).items():
        _write(ws, rel, text)


def solve(ws, seed):
    for rel, text in _files(True).items():
        _write(ws, rel, text)


# ---------------------------------------------------------------- grading

def _snap(catalog, warehouse):
    c = sqlite3.connect(catalog)
    w = sqlite3.connect(warehouse)
    try:
        return {
            "products": c.execute("select sku, name, price_cents from products order by sku").fetchall(),
            "stock": w.execute("select sku, qty from stock order by sku").fetchall(),
            "applied": w.execute("select change_id from applied_changes order by change_id").fetchall(),
        }
    finally:
        c.close()
        w.close()


def _oracle(snap, changes, tax_bp):
    prices = {s: p for s, _, p in snap["products"]}
    stock = {s: q for s, q in snap["stock"]}
    applied_ids = {r[0] for r in snap["applied"]}
    touched, n_applied, n_skipped = set(), 0, 0
    for ch in changes:
        if ch["change_id"] in applied_ids:
            n_skipped += 1
            continue
        applied_ids.add(ch["change_id"])
        sku = ch["sku"].strip().upper()
        if "price_cents" in ch:
            prices[sku] = ch["price_cents"]
        if "discount_pct" in ch:
            prices[sku] = prices[sku] * (100 - ch["discount_pct"]) // 100
        stock[sku] += ch.get("qty_delta", 0)
        touched.add(sku)
        n_applied += 1
    gross = {s: prices[s] + (prices[s] * tax_bp + 5000) // 10000 for s in touched}
    return ({"prices": prices, "stock": stock, "applied": applied_ids},
            {"applied": n_applied, "skipped": n_skipped, "gross": gross})


def _fresh(ws):
    root = Path(tempfile.mkdtemp(prefix="invsync-grade-"))
    shutil.copytree(ws / "data", root / "data")
    return root / "data" / "catalog.db", root / "data" / "warehouse.db"


def _no_locks(catalog, warehouse):
    for path in (catalog, warehouse):
        c = sqlite3.connect(path, timeout=0.5)
        try:
            c.execute("begin immediate")
            c.rollback()
        finally:
            c.close()
    return True


def grade(ws, seed):
    import importlib
    ws = Path(ws)
    try:
        sync_mod = importlib.import_module("invsync.sync")
        models = importlib.import_module("invsync.models")
        pricing = importlib.import_module("invsync.pricing")
    except Exception as e:
        return [("invsync modules import", False, f"{type(e).__name__}: {e}")]

    out = []
    snap0_cat, snap0_wh = _fresh(ws)
    base = _snap(snap0_cat, snap0_wh)
    tax = 1000
    good = [
        {"change_id": "c1", "sku": " sku-001 ", "qty_delta": 5},
        {"change_id": "c2", "sku": "SKU-002", "price_cents": 1000, "discount_pct": 10},
        {"change_id": "c3", "sku": "sku-003", "qty_delta": -2, "discount_pct": 25},
        {"change_id": "c4", "sku": "SKU-001", "discount_pct": 50},
        {"change_id": "c5", "sku": "SKU-004", "qty_delta": 0},
    ]
    want_state, want_res = _oracle(base, good, tax)

    cat, wh = _fresh(ws)
    try:
        res = sync_mod.sync(cat, wh, good, tax_bp=tax)
    except Exception as e:
        out.append(("basic batch applies", False, f"{type(e).__name__}: {e}"))
        res = None
    if res is not None:
        out.append(("result counts and gross prices match", res == want_res,
                    f"got {res} want {want_res}"))
        after = _snap(cat, wh)
        got_prices = {s: p for s, _, p in after["products"]}
        out.append(("products: normalized skus, each discount applied once",
                    got_prices == want_state["prices"],
                    f"SKU-002 got {got_prices.get('SKU-002')} want {want_state['prices']['SKU-002']}; "
                    f"SKU-001 got {got_prices.get('SKU-001')} want {want_state['prices']['SKU-001']}"))
        out.append(("warehouse: stock deltas and applied_changes",
                    dict(after["stock"]) == want_state["stock"]
                    and {r[0] for r in after["applied"]} == want_state["applied"], ""))
        try:
            again = sync_mod.sync(cat, wh, good, tax_bp=tax)
            out.append(("re-running the same batch is a no-op",
                        again == {"applied": 0, "skipped": 5, "gross": {}} and _snap(cat, wh) == after,
                        str(again)))
        except Exception as e:
            out.append(("re-running the same batch is a no-op", False, f"{type(e).__name__}: {e}"))
        try:
            out.append(("no locks held after sync", _no_locks(cat, wh), ""))
        except Exception as e:
            out.append(("no locks held after sync", False, f"{type(e).__name__}: {e}"))

    bad = [
        {"change_id": "x1", "sku": "SKU-005", "qty_delta": 1},
        {"change_id": "x2", "sku": "NOPE-9", "qty_delta": 1},
        {"change_id": "x3", "sku": "SKU-006", "price_cents": 1},
    ]
    cat, wh = _fresh(ws)
    before = _snap(cat, wh)
    try:
        sync_mod.sync(cat, wh, bad, tax_bp=tax)
        raised = False
    except Exception:
        raised = True
    out.append(("unknown sku in batch raises and writes nothing (both DBs)",
                raised and _snap(cat, wh) == before, f"raised={raised}"))

    neg = [{"change_id": "y1", "sku": "SKU-007", "price_cents": 5, "qty_delta": 1},
           {"change_id": "y2", "sku": "SKU-008", "qty_delta": -9999}]
    cat, wh = _fresh(ws)
    before = _snap(cat, wh)
    try:
        sync_mod.sync(cat, wh, neg, tax_bp=tax)
        raised = False
    except Exception:
        raised = True
    out.append(("negative stock later in batch raises and writes nothing",
                raised and _snap(cat, wh) == before, f"raised={raised}"))

    lock = [{"change_id": "z1", "sku": "SKU-005", "price_cents": 777, "qty_delta": 1},
            {"change_id": "z2", "sku": "LOCKED-1", "qty_delta": 1}]
    cat, wh = _fresh(ws)
    before = _snap(cat, wh)
    try:
        sync_mod.sync(cat, wh, lock, tax_bp=tax)
        raised = False
    except Exception:
        raised = True
    after = _snap(cat, wh)
    out.append(("warehouse write failure rolls back the catalog too",
                raised and after == before,
                f"raised={raised} catalog_changed={after['products'] != before['products']}"))

    cat, wh = _fresh(ws)
    try:
        sync_mod.sync(cat, wh, [{"change_id": "t1", "sku": "SKU-009", "qty_delta": 0}], tax_bp=2000)
        ok_tax = True
    except Exception:
        ok_tax = False
    try:
        pure = (pricing.price_with_tax(1000, 1000) == 1100 and pricing.price_with_tax(1000, 2000) == 1200
                and pricing.price_with_tax(1000, 1000) == 1100 and pricing.price_with_tax(5, 1000) == 6
                and pricing.price_with_tax(1000, 0) == 1000)
        out.append(("pricing.price_with_tax is pure (no leak across tax rates)", pure and ok_tax, ""))
    except Exception as e:
        out.append(("pricing.price_with_tax is pure", False, f"{type(e).__name__}: {e}"))

    try:
        out.append(("pricing.apply_discount floors", pricing.apply_discount(999, 10) == 899
                    and pricing.apply_discount(100, 0) == 100, ""))
        out.append(("models.normalize_sku exported from models",
                    models.normalize_sku("  abc-1 ") == "ABC-1", ""))
    except Exception as e:
        out.append(("pricing / models helpers", False, f"{type(e).__name__}: {e}"))
    return out
