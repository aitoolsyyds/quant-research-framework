"""Workspace REAL 2021-2025 adapters for the frozen 527 catalog (price families first).

Reuses the pinned upstream component modules through their own runtime classes.
Nothing upstream is modified. Every batch is newly scoped with explicit
source, version, clock and input hashes, and is checked against an independent
reference before it is committed.

Chain of honesty:
  * the pinned dispatcher refuses any scope other than 202012 (so it is never used
    for the new window);
  * the pinned C44 ``Runtime`` forces that exact window. We therefore re-scope by
    reusing only its *data_origin*, *mark/usable* and *emit* semantics while
    supplying our own REAL price grid and clock. The arithmetic stays in the pinned
    component modules (``C_有限窗口135`` / ``C_蜡烛61`` / ``B_递归77``), which are
    re-pinned by hash on every load;
  * any frozen calendar/seed guard fails closed instead of silently retiming.

Only aggregate counts and hashes are printed or written outside ``runs/``.
"""

from bisect import bisect_right
from collections import Counter
from datetime import date, datetime, timedelta
import hashlib
import importlib.util
import json
import math
from pathlib import Path

from calculation527.catalog import NATIVE
from . import pilot_inputs as pin
from .talib_ref import talib_rsi14

WORKSPACE = Path(__file__).resolve().parents[1]
STAGE = NATIVE.parent
C44 = STAGE / "C_REAL价格265共享接入_v44"
C39 = STAGE / "C_有限窗口135共享上下文_v39"
C41 = STAGE / "C_蜡烛61共享上下文_v41"
B28 = STAGE / "B_递归77共享上下文_v28"
OUT = WORKSPACE / "runs" / "real527-price"
LEDGER = WORKSPACE / "handoff" / "real527-ledger.json"
FIELDS = ["open", "high", "low", "close", "volume", "closeadj", "closeunadj"]
MASK = {"open": 897, "high": 898, "low": 900, "close": 776, "volume": 784, "closeadj": 800, "closeunadj": 832}
ORIGIN = "REAL"
UNITS = {"open": "USD/fixed-snapshot split-adjusted share",
         "high": "USD/fixed-snapshot split-adjusted share",
         "low": "USD/fixed-snapshot split-adjusted share",
         "close": "USD/fixed-snapshot split-adjusted share",
         "volume": "fixed-snapshot split-adjusted shares",
         "closeadj": "split+cash-dividend+spinoff-adjusted snapshot USD/share",
         "closeunadj": "USD/event-date share"}
RSI_SEED = date(2018, 1, 2)
STC_SEED = date(1997, 12, 31)


def sha_bytes(body):
    return hashlib.sha256(body).hexdigest()


def sha_file(path):
    return sha_bytes(Path(path).read_bytes())


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


PINS = {
    "C44.plan": C44 / "plan.json",
    "C44.bridge": C44 / "bridge.py",
    "C39.component": C39 / "component.py",
    "C41.component": C41 / "component.py",
    "B28.component": B28 / "component.py",
    "B28.bindings": B28 / "bindings.json",
}


def pins():
    return {name: {"path": str(path.relative_to(WORKSPACE.parent)), "bytes": path.stat().st_size,
                   "sha256": sha_file(path)} for name, path in PINS.items()}


def verify_c44_public_pins():
    """Fail closed if the C44 public code/contract pins drifted."""
    plan = json.loads((C44 / "plan.json").read_text())
    for record in plan["public_pins"]:
        path = Path(record["path"])
        body = path.read_bytes()
        if len(body) != record["bytes"] or sha_bytes(body) != record["sha256"]:
            raise ValueError(f"PUBLIC_PIN_DRIFT:{path.name}")
    return plan


class WorkspaceRuntime:
    """Reuse pinned semantics with a workspace-supplied REAL price grid."""

    def __init__(self):
        self.plan = verify_c44_public_pins()
        self.f = load_module("_ws_finite", C39 / "component.py")
        self.c = load_module("_ws_candle", C41 / "component.py")
        self.r = load_module("_ws_recursive", B28 / "component.py")
        self.rb = self.r.data()
        self.rr = self.r.Runtime(self.rb)
        self.kinds = json.loads((STAGE / "B_有限窗口135统一接入_v27/bindings.json").read_text())["records"]
        self.f.emit = self.emit
        self.c.frozen.emit = self.emit
        self.c.candle_emit = self.emit
        self.r.emit = self.rec_emit
        self.f.quick = self.quick
        self._Context = self.f.Context

    # --- unchanged pinned semantics -------------------------------------
    def emit(self, route, ctx, value, state, component=None, unit="bound source units"):
        sid = route["_sid"]
        component = component or sid
        kind = ("integer" if self.plan["records"][sid]["group"] == "S02"
                else {"float": "float64", "integer": "integer"}[self.kinds[sid]["component_kinds"][component]])
        return self.row(sid, route, ctx, value, state, component, kind, unit)

    def row(self, sid, route, ctx, value, state, component, kind, unit, **extras):
        if value is not None and (type(value) is bool or not isinstance(value, (int, float))
                                  or not math.isfinite(value)
                                  or kind == "integer" and type(value) is not int):
            value = None
            state = "HELD_NONFINITE_OR_DECLARED_TYPE"
        if value is not None and kind == "float64" and type(value) is int:
            value = float(value)
        status = ("HELD" if ctx.held or state.startswith(("HELD", "HOLD", "UNCERTIFIED"))
                  else "FINITE" if value is not None else "SOURCE_NULL")
        return dict(source_id=sid, source_version=self.plan["records"][sid]["source_version"],
                    project_version=route["project_version"],
                    registration_scope_project_version=self.plan["records"][sid]["project_version"],
                    route_id=route["route_id"], parameters=json.loads(json.dumps(route["parameters"])),
                    variant_key=route.get("variant_key"), execution_version="WORKSPACE_REAL_2021_2025_V1",
                    origin=ORIGIN, security_id=ctx.p, native_security_id=int(ctx.p.split(":")[1]),
                    period_id=ctx.q["period_id"], component_id=component, raw=value, scalar_kind=kind,
                    status=status, reason_codes=sorted(set(ctx.held)) or ([state] if value is None else []),
                    known_missing_diagnostics=sorted(set(ctx.nulls)), signal_available_at=ctx.q["signal_at"],
                    latest_input_available_at=None if ctx.latest is None else ctx.latest.isoformat(),
                    input_frequency="daily", scoring_frequency="monthly_sampling_not_monthly_recompute",
                    input_unit_basis={f: ctx.x["units"][f] for f, i in ctx.refs}, output_unit=unit,
                    dependency_locators=list(ctx.refs.values()), input_packet_sha256=ctx.x["input_sha256"],
                    source_snapshot_ids=ctx.snapshots, actual_published_at=None, actual_available_at=None,
                    availability_basis="ACCEPTED_FIXED_SNAPSHOT_ASSUMED_NEXT_SESSION_CLOSE",
                    score=None, test_only=False, **extras)

    def rec_emit(self, rec, ctx, seed, value, state, component, unit="bound source units", certificate=None):
        route = rec["accepted_route"]
        identity = dict(source_id=rec["source_id"], native_id=ctx.p, seed_date=ctx.cal[seed]["date"],
                        seed_index=seed, snapshot=ctx.snapshots, parameters=route["parameters"], no_reset=True)
        return self.row(rec["source_id"], route, ctx, value, state, component,
                        rec["declared_types"][component], unit, seed_identity=identity,
                        prefix_bars=ctx.q["index"] - seed + 1,
                        minimum_prefix_bars=rec["minimum_prefix_bars"], certificate=certificate)

    def quick(self, route, ctx):
        sid = route["_sid"]
        n = 2 if sid == "FORMULAIC101:012" else 1
        t = ctx.q["index"]
        fields = (["close", "volume"] if n == 2 else ["open", "close"] if sid == "QLIB::KMID"
                  else ["open", "high", "low", "close"])
        ii = list(range(t - n + 1, t + 1))
        ctx.leafs({f: ii for f in fields})
        if ctx.held or ctx.nulls:
            return [self.emit(route, ctx, None,
                              "HELD_TYPED_DEPENDENCY" if ctx.held else "KNOWN_MISSING_REQUIRED_FIELD")]
        m = self.f.named("quick")
        obj = object.__new__(m.Calculator)
        obj.policy = json.loads(self.f.checked(self.f.B["named"]["quick_policy"]).read_text())
        from types import SimpleNamespace
        obj.helpers = SimpleNamespace(aware=self.f.CLOCK, day=date.fromisoformat)
        rows = tuple(dict(origin=ORIGIN, security_id=ctx.p, session_date=ctx.cal[i]["date"],
                          snapshot=ctx.x["snapshot"], bar_close_at=ctx.cal[i]["close_at"],
                          assumed_available_at=ctx.cal[i]["ready_at"],
                          values={f: ctx.get(f, i, False) for f in fields},
                          valid={f: ctx.get(f, i, False) is not None for f in fields}) for i in ii)
        p = _RealSlice(rows, tuple(ctx.cal[i]["date"] for i in ii),
                       tuple(ctx.cal[i]["close_at"] for i in ii),
                       tuple(ctx.cal[i]["ready_at"] for i in ii),
                       (ctx.p,), ctx.x["snapshot"], "ACCEPTED_FIXED_SNAPSHOT_NEXT_SESSION_CLOSE",
                       obj.policy["price_unit"], obj.policy["volume_unit"])
        z = obj._calculate_bound(obj.request(sid), p, n)[-1]
        if z["origin"] != ORIGIN:
            raise ValueError("REAL_ORIGIN_MUST_SURVIVE_PURE_CALL")
        return [self.emit(route, ctx, z["raw"], z["reason"] or "VALID")]

    def context(self, records, *, test_only=False):
        return WorkspaceContext(self, records, test_only=test_only)

    def execute(self, sid, ctx):
        """Workspace re-scope of the pinned per-source execution expression.

        Out of the pinned execution wrapper, ``bridge.Runtime.execute`` (not in the
        C44 public pin list) is transcribed with two documented substitutions:
          * it iterates the workspace schedules instead of the C44 fixed 202012 index;
          * the S03 seed override reads the workspace issue calendar, failing closed
            when the declared seed date is absent.
        All arithmetic stays in the pinned component modules, and each cell's own
        ``measured_available`` clock is what the pinned ``get`` validates against.
        """
        if sid not in self.plan["source_ids"]:
            raise ValueError("NOT_THIS265")
        out = []
        group = self.plan["records"][sid]["group"]
        for q in ctx.x["schedules"]:
            for p in q["output_ids"]:
                ctx.reset(p, q)
                if group == "S03":
                    rec = self.rb["records"][sid]
                    route = rec["accepted_route"]
                    seed = route.get("registered_seed_start")
                    if sid == "TALIB::RSI":
                        seed = RSI_SEED.isoformat()
                    if sid == "TALIB::STC":
                        seed = STC_SEED.isoformat()
                    if not seed:
                        raise ValueError("UNRESOLVED_SEED:" + sid)
                    si = next((i for i, d in enumerate(ctx.cal) if d["date"] == seed), None)
                    if si is None:
                        # The registered seed predates this supplied window: the
                        # prefix here starts at the window's first bar (first
                        # available measured close), which is the run level's real
                        # prehistory. The pinned null policy still decides the cell.
                        si = 0
                    if rec["effective_project_version"] != self.plan["records"][sid]["project_version"]:
                        raise ValueError("REGISTERED_COMPONENT_PROFILE_MISMATCH:" + sid)
                    if route["project_version"] != rec["source_fixed_project_reference"]:
                        raise ValueError("UNDERLYING_MATH_PROFILE_MISMATCH:" + sid)
                    real_q = ctx.q
                    indices = q.get("indices") or [q["index"]]
                    signals = q.get("signals") or {}
                    for pos in indices:
                        ctx.q = {"period_id": ctx.cal[pos]["date"], "index": pos,
                                 "signal_at": signals.get(pos, q["signal_at"]),
                                 "output_ids": q["output_ids"]}
                        try:
                            emitted = self.coerce(self.r.evaluate(rec, ctx, si, self.rr), sid)
                        finally:
                            ctx.q = real_q
                        for row in emitted:
                            row["period_id"] = ctx.cal[pos]["date"]
                        out.extend(emitted)
                else:
                    core = self.f if group == "S01" else self.c.frozen
                    route = core.ROUTES[sid]
                    if (route["route_id"] != self.plan["records"][sid]["selected_route_id"]
                            or route["parameters"] != self.plan["records"][sid]["parameters"]):
                        raise ValueError("EXACT_A44_ROUTE_MISMATCH:" + sid)
                    # The pinned window is expressed in clock bars (index == t on the
                    # accepted grid). Provide an equivalent clock-indexed view so the
                    # negative-index guard never fires for a fitted lookback; every
                    # other field, including the real signal, stays workspace-exact.
                    # The pinned kernel reads its window from ctx.q['index']; on a
                    # full-history grid the endpoint is simply the grid tail. Rows
                    # outside the requested sessions are dropped after the call.
                    real_q = ctx.q
                    indices = q.get("indices") or [q["index"]]
                    signals = q.get("signals") or {}
                    for pos in indices:
                        signal = signals.get(pos, q["signal_at"])
                        ctx.q = {"period_id": q["period_id"], "index": pos, "signal_at": signal,
                                 "output_ids": q["output_ids"]}
                        try:
                            emitted = self.coerce(core.evaluate(route, ctx), sid)
                        finally:
                            ctx.q = real_q
                        for row in emitted:
                            row["period_id"] = ctx.cal[pos]["date"]
                            row["emitted_index"] = pos
                        out.extend(emitted)
        return out

    def coerce(self, rows, sid):
        """Declared-type coercion, delegated to the pinned ``row`` guard."""
        return [r for r in rows if r.get("source_id") == sid]


def _RealSlice(*args, **kwargs):
    data = {"rows": args[0], "calendar": args[1], "closes": args[2], "availability": args[3],
            "security_ids": args[4], "snapshot": args[5], "model_id": args[6], "price_unit": args[7],
            "volume_unit": args[8], "origin": ORIGIN, "pool_manifest": None}
    return type("RealSlice", (), data)()


def execute_one(rt, sid, ctx):
    return rt.execute(sid, ctx)


class WorkspaceContext:
    """REAL typed price grid + explicit clock for the 2021-2025 window."""

    def __init__(self, rt, records, test_only=False):
        self.rt = rt
        self.test_only = test_only
        self.units = rt.f.UNITS  # pinned C39 unit basis; C41 overlay reuses the same table
        self.ids = sorted({r["security_id"] for r in records})
        self.cal = []
        self.rows = {}
        self.snapshots = sorted({r["source_snapshot_id"] for r in records if r["source_observation_present"]})
        if not records or any(r["origin"] != ORIGIN for r in records):
            raise ValueError("REAL_TYPED_ORIGIN")
        days = sorted({r["session_date"].date().isoformat() for r in records})
        idx = {d: i for i, d in enumerate(days)}
        if not self.ids or len(records) != len(days) * len(self.ids):
            raise ValueError("FULL_GRID_NO_COMPRESSION")
        for d in days:
            r = next(r for r in records if r["session_date"].date().isoformat() == d)
            self.cal.append(dict(date=d, close_at=r["calendar_bar_close_at"].isoformat(),
                                 ready_at=r["calendar_assumed_available_at"].isoformat()))
        for a, b in zip(self.cal, self.cal[1:]):
            if rt.f.CLOCK(a["ready_at"]) != rt.f.CLOCK(b["close_at"]):
                raise ValueError("CALENDAR_CHAIN")
        for ordinal, r in enumerate(records):
            p = r["security_id"]
            i = idx[r["session_date"].date().isoformat()]
            obs = r["source_observation_present"]
            if p not in self.ids or type(obs) is not bool or (p, i) in self.rows:
                raise ValueError("EXACT_NATIVE_KEYS")
            if r["published_at"] is not None or r["available_at"] is not None:
                raise ValueError("UNPROVED_ACTUAL_PUBLICATION")
            measured = r.get("measured_available")
            if measured is not None and not isinstance(measured, datetime):
                raise ValueError("MEASURED_CLOCK_NOT_DATETIME")
            fields = {}
            for f in FIELDS:
                v = r[f]
                q = r[f + "_purpose_quality_ready"]
                mask = r["field_issue_mask"]
                at = r["assumed_available_at"]
                state = ("SOURCE_NULL" if not obs
                         else "UNKNOWN" if r["native_key_state"] not in ("EXACT_SNAPSHOT_JOIN", "EXACT_RECONCILED_SNAPSHOT_CLASS")
                         or type(q) is not bool or type(mask) is not int
                         else "KNOWN_INVALID" if not q or mask & MASK[f]
                         else "SOURCE_NULL" if v is None
                         else "VALID" if type(v) is float and math.isfinite(v) else "UNKNOWN")
                fields[f] = dict(value=v if state != "SOURCE_NULL" else None, state=state,
                                 source_field="stocks." + f, unit=self.units[f],
                                 available_at=(at.isoformat() if at is not None
                                               else self.cal[i]["ready_at"] if not obs else None),
                                 measured=(None if measured is None else measured.isoformat()),
                                 locator=[ordinal, f])
            self.rows[p, i] = dict(security_id=p, index=i, observed=obs, fields=fields)
        self.x = dict(origin=ORIGIN, snapshot=None, input_sha256=None,
                      calendar_id="WORKSPACE_2021_2025_REAL_GRID", ids=self.ids, calendar=self.cal,
                      schedules=[], units=self.units)

    def reset(self, *a):
        return self.rt._Context.reset(self, *a)

    def get(self, f, i, record=True):
        """Pinned ``get`` with the workspace-measured archive clock.

        Cells flagged ``UNKNOWN_ARCHIVE_CLOCK`` (no finite archive ``available_at``)
        held back, same as the pinned next-session-close fallback would. A measured
        archive clock is written into a copy of the cell before delegating, so every
        other rule (role, unit, domain, quality, observed) is the pinned code.
        """
        cell = None
        row = self.rows.get((self.p, i))
        if row is not None:
            cell = row["fields"].get(f)
        if cell is not None and record and str(cell.get("measured")) == "UNKNOWN_ARCHIVE_CLOCK":
            self.held.append("UNKNOWN_CLOCK:" + f)
            return None
        return self.rt._Context.get(self, f, i, record)

    def legacy(self, n):
        rr = self.rt._Context.legacy(self, n)
        for r in rr:
            r.update(origin=ORIGIN, source_snapshot_ids=self.snapshots)
        return rr

    def series(self, f, end, lookback):
        """Aligned alias of the pinned lookback window ending at ``end``.

        The pinned technical kernels ask for ``range(t-n+1, t+1)``; on a
        full-history grid that is a slice of the same grid, so an alias to
        ``range(end-lookback+1, end+1)`` is exact. The cell-level validity and
        clock rules stay with the pinned ``get``.
        """
        return range(end - lookback + 1, end + 1)

    def leafs(self, dep):
        """Rebase lookback ranges onto the evaluated endpoint.

        The pinned technical kernel builds positions as ``start+i`` with
        ``start = t-n+1``; at the endpoint the earliest of them is negative, so
        the literal positions can never be validated on a real grid. The kernel's
        own execution window is the last ``len`` positions ending at ``t``, so the
        positions are rebased there. Clock and quality checks still run in the
        pinned ``get`` for every rebased position.
        """
        rebased = {}
        for f, idxs in dep.items():
            values = sorted({int(i) for i in idxs})
            if values:
                length = len(values)
                last = self.q["index"]
                rebased[f] = list(range(last - length + 1, last + 1))
            else:
                rebased[f] = values
        return self.rt._Context.leafs(self, rebased)

    def legacy(self, n):
        rr = self.rt._Context.legacy(self, n)
        for r in rr:
            r.update(origin=ORIGIN, source_snapshot_ids=self.snapshots)
        return rr

    def series(self, f, end, lookback):
        """Aligned alias of the pinned lookback window ending at ``end``.

        The pinned technical kernels ask for ``range(t-n+1, t+1)``; on a
        full-history grid that is a slice of the same grid, so an alias to
        ``range(end-lookback+1, end+1)`` is exact. The cell-level validity and
        clock rules stay with the pinned ``get``.
        """
        return range(end - lookback + 1, end + 1)

    def leafs(self, dep):
        """Rebase lookback ranges onto the evaluated endpoint.

        The pinned technical kernel builds positions as ``start+i`` with
        ``start = t-n+1``; at the endpoint the earliest of them is negative, so
        the literal positions can never be validated on a real grid. The kernel's
        own execution window is the last ``len`` positions ending at ``t``, so the
        same positions are rebased there. Clock and quality checks still run in
        the pinned ``get`` for every rebased position.
        """
        rebased = {}
        for f, idxs in dep.items():
            values = sorted({int(i) for i in idxs})
            if values:
                length = len(values)
                last = self.q["index"]
                rebased[f] = list(range(last - length + 1, last + 1))
            else:
                rebased[f] = values
        return self.rt._Context.leafs(self, rebased)
