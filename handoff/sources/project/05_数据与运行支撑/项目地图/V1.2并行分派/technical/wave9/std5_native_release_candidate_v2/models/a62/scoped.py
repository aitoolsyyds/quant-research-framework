"""Scoped ARTIFICIAL supply for the selected PRICE265 profiles."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import date
from hashlib import sha256
from pathlib import Path
from threading import RLock
import importlib.machinery
import importlib.util
import json
import math
import sys

H = Path(__file__).resolve().parent
P = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1')
C44 = P / "C_REAL价格265共享接入_v44"
C39 = Path('/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/wave9/std5_native_release_candidate_v2/models/c39')
C41 = P / "C_蜡烛61共享上下文_v41"
B28 = P / "B_递归77共享上下文_v28"
D46 = P / "D_REAL统一计算入口_v46"
B46 = P / "B_最终计算组合入口候选_v46"
B47 = P / "B_正式范围八类最小适配审计_v47"
C7 = P / "C_横截面时序组合计算_v2"
VERSION = "A62_PRICE265_ARTIFICIAL_SCOPED_V1"
LOCK = RLock()


def digest(obj):
    return sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False, allow_nan=False,
                             separators=(",", ":")).encode()).hexdigest()


class PublicInputs:
    """One per API. Only explicit control artifacts and accepted runtime pins."""
    def __init__(self):
        self.cache = {}
        self.pins = {}
        self.reads = []

    def read(self, path):
        path = Path(path).resolve()
        if path not in self.pins:
            raise ValueError(f"Unlisted public dependency: {path}")
        if path not in self.cache:
            raw = self.raw_bytes(path)
            expected = self.pins[path]
            if len(raw) != expected["bytes"] or sha256(raw).hexdigest() != expected["sha256"]:
                raise ValueError(f"Public dependency drift: {path}")
            self.reads.append(dict(path=str(path), bytes=len(raw), sha256=expected["sha256"]))
            self.cache[path] = raw
        return self.cache[path]

    raw_bytes = staticmethod(Path.read_bytes)

    def add(self, pins):
        for pin in pins:
            path = Path(pin["path"]).resolve()
            if path.name == "dependency_windows.json" or path.suffix not in {".py", ".json", ".dylib", ".c", ".md", ".so", ".csv", ".txt"}:
                raise ValueError(f"Unexpected file type for public pin: {path}")
            old = self.pins.setdefault(path, pin)
            if any(old[k] != pin[k] for k in ("bytes", "sha256")):
                raise ValueError(f"Conflicting public pins: {path}")

    def manifest(self, folder, names):
        path = folder / "delivery_manifest.json"
        raw = self.raw_bytes(path)
        self.reads.append(dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest()))
        rows = json.loads(raw)["files"]
        if isinstance(rows, dict):
            rows = rows.values()
        by_path = {Path(r.get("path", folder / r.get("relative_path", ""))).resolve(): r for r in rows}
        self.add(dict(by_path[(folder / n).resolve()], path=str((folder / n).resolve())) for n in names)
        return {n: json.loads(self.read(folder / n)) for n in names if n.endswith(".json")}

    def module(self, path, name):
        spec = importlib.util.spec_from_file_location(name, path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        exec(compile(self.read(path), str(path), "exec"), vars(mod))
        return mod

    @contextmanager
    def session(self):
        # Existing pure modules re-verify code/contract pins through Path. Cache the
        # reviewed buffers during this synchronous call, without changing frozen code.
        with LOCK:
            old_bytes, old_text = Path.read_bytes, Path.read_text
            prefix = str(P.parent.parent) + "/"

            def is_local(path):
                return str(path.resolve()).startswith(prefix)

            def use_bytes(path):
                return self.read(path) if is_local(path) else old_bytes(path)

            def use_text(path, encoding=None, errors=None, **kwargs):
                if is_local(path):
                    return self.read(path).decode(encoding or "utf-8", errors or "strict")
                return old_text(path, encoding=encoding, errors=errors, **kwargs)

            loader_class = importlib.machinery.SourceFileLoader
            old_get_code = loader_class.get_code

            def get_code(loader, name):
                path = Path(loader.path)
                if is_local(path):
                    return compile(self.read(path), str(path), "exec")
                return old_get_code(loader, name)

            saved_path = sys.path[:]
            loader_class.get_code = get_code
            Path.read_bytes, Path.read_text = use_bytes, use_text
            try:
                yield
            finally:
                Path.read_bytes, Path.read_text = old_bytes, old_text
                loader_class.get_code = old_get_code
                sys.path[:] = saved_path


class API:
    def __init__(self):
        self.public = PublicInputs()
        self.plan = self.public.manifest(C44, ["bridge.py", "plan.json"])["plan.json"]
        self.public.add(self.plan["public_pins"])
        self.public.manifest(C39, ["component.py", "routes135.json", "runtime_bindings.json"])
        candle = self.public.manifest(C41, ["component.py", "routes61.json", "actual_OHLC_dependencies.json",
                                            "runtime_additions.json"])
        self.public.add(candle["runtime_additions.json"])
        self.rec = self.public.manifest(B28, ["component.py", "bindings.json"])["bindings.json"]
        self.public.add(self.rec["public_code_pins"])
        self.public.add(json.loads(self.public.read(C39 / "runtime_bindings.json"))["closure"])
        self.public.manifest(B46, ["entry.py"])
        self.public.manifest(C7, ["operators.py"])
        audit = self.public.manifest(B47, ["source_index527.json", "family_audit.json"])["source_index527.json"]
        catalog = self.public.manifest(D46, ["catalog.json"])["catalog.json"]["records"]
        sources = {r["source_id"] for r in audit["rows"] if r["family"] == "PRICE265"}
        self.sources = tuple(self.plan["source_ids"])
        if len(self.sources) != 265 or set(self.sources) != sources:
            raise ValueError("PRICE265 source partition drift")
        self.catalog = {sid: catalog[sid] for sid in self.sources}
        with self.public.session():
            self.finite = self.public.module(C39 / "component.py", "_a62_c39")
            self.candle = self.public.module(C41 / "component.py", "_a62_c41").frozen
            self.recursive = self.public.module(B28 / "component.py", "_a62_b28")
            self.runtime = self.recursive.Runtime(self.rec)
        self.routes = {}
        self.seeds = {}
        for sid in self.sources:
            group = self.plan["records"][sid]["group"]
            frozen = self.plan["records"][sid]
            if group == "S03":
                rec = self.rec["records"][sid]
                route = rec["accepted_route"]
                seed = {"TALIB::RSI": "2018-01-02", "TALIB::STC": "1997-12-31"}.get(
                    sid, route.get("registered_seed_start"))
                if not seed or rec["effective_project_version"] != frozen["project_version"]:
                    raise ValueError(f"Recursive seed/profile drift: {sid}")
                self.seeds[sid] = seed
                effective_version = rec["source_fixed_project_reference"]
                outputs = rec["outputs"]
            else:
                core = self.finite if group == "S01" else self.candle
                route = core.ROUTES[sid]
                effective_version = route["project_version"]
                outputs = route.get("outputs") or [sid]
            contract = self.catalog[sid]
            if (route["route_id"] != frozen["selected_route_id"]
                or route["parameters"] != contract["parameters"]
                or effective_version != contract["effective_project_version"]
                or outputs != contract["components"]):
                raise ValueError(f"PRICE265 selected route drift: {sid}")
            self.routes[sid] = route

    def prepare(self, packet):
        return Prepared(self, packet)

    def bind(self, prepared, schedules, sources=None):
        if type(prepared) is not Prepared or prepared.api is not self:
            raise ValueError("Use this API's prepared context")
        selected = list(self.sources) if sources is None else list(sources)
        if not selected or len(set(selected)) != len(selected) or not set(selected) <= self.catalog.keys():
            raise ValueError("Exact PRICE265 source subset required")
        schedules = prepared.schedule(schedules)
        keys = [[sid, q["period_id"], pid, c] for q in schedules for pid in q["output_ids"]
                for sid in selected for c in self.catalog[sid]["components"]]
        return dict(version=VERSION, origin="ARTIFICIAL", prepared_hash=prepared.prepared_hash,
                    input_hash=prepared.input_hash, schedules=schedules, sources=selected,
                    source_hashes={s: self.catalog[s]["contract_hash"] for s in selected}, keys=keys)

    def calculate(self, prepared, scope):
        if type(prepared) is not Prepared or prepared.api is not self:
            raise ValueError("Use this API's prepared context")
        if prepared.binding() != prepared.prepared_hash:
            raise ValueError("Prepared rows, indexes or calendar changed")
        if digest(scope) != digest(self.bind(prepared, scope["schedules"], scope["sources"])):
            raise ValueError("Scope binding mismatch")
        out = []
        ctx = prepared.context
        with self.public.session(), self.recursive.isolated():
            for q in scope["schedules"]:
                for pid in q["output_ids"]:
                    for sid in scope["sources"]:
                        ctx.reset(pid, q)
                        out.extend(self._evaluate(ctx, sid, prepared))
        keys = [(r["source_id"], r["period_id"], r["security_id"], r["component_id"]) for r in out]
        if len(set(keys)) != len(keys) or set(keys) != set(map(tuple, scope["keys"])):
            raise ValueError("Incomplete or duplicate PRICE265 output components")
        return out

    def _evaluate(self, ctx, sid, prepared):
        group = self.plan["records"][sid]["group"]
        if group == "S03":
            seed_date = self.seeds[sid]
            seed = prepared.index.get(seed_date)
            rec = self.rec["records"][sid]
            if seed_date > ctx.cal[ctx.q["index"]]["date"] or seed is None:
                reason = "BEFORE_REGISTERED_SEED" if seed_date > ctx.cal[ctx.q["index"]]["date"] else "DECLARED_SEED_NOT_IN_SUPPLIED_PREFIX"
                status = "SOURCE_NULL" if reason == "BEFORE_REGISTERED_SEED" else "HELD"
                rows = [dict(component_id=c, raw=None, status=status, reason_codes=[reason],
                             dependency_locators=[], latest_input_available_at=None,
                             seed_identity=dict(seed_date=seed_date, policy=rec["seed_policy"]))
                        for c in rec["outputs"]]
            else:
                rows = self.recursive.evaluate(rec, ctx, seed, self.runtime)
        else:
            core = self.finite if group == "S01" else self.candle
            rows = core.evaluate(self.routes[sid], ctx)
        return [self._normalize(row, ctx, sid, prepared) for row in rows]

    def _normalize(self, row, ctx, sid, prepared):
        contract = self.catalog[sid]
        c = row["component_id"]
        kind = contract["raw_kind_contract"]
        kind = kind[c] if isinstance(kind, dict) else kind
        if kind == "float":
            kind = "float64"
        raw = row["raw"]
        state = {"VALID": "FINITE", "NULL": "SOURCE_NULL"}.get(row["status"], row["status"])
        reasons = row["reason_codes"]
        if raw is not None and (type(raw) not in (int, float) or not math.isfinite(raw)
                                or kind == "integer" and type(raw) is not int):
            raw, state, reasons = None, "HELD", [*reasons, "NONFINITE_OR_DECLARED_KIND"]
        if state != "FINITE":
            raw = None
        elif kind == "float64":
            raw = float(raw)
        return dict(row, source_id=sid, source_version=contract["source_version"],
                    project_version=contract["effective_project_version"], origin="ARTIFICIAL",
                    security_id=ctx.p, period_id=ctx.q["period_id"], observation_endpoint=ctx.cal[ctx.q["index"]]["date"],
                    signal_available_at=ctx.q["signal_at"], execution_version=VERSION,
                    parameters=deepcopy(contract["parameters"]), raw=raw, scalar_kind=kind,
                    status=state, reason_codes=reasons, input_hash=prepared.input_hash,
                    route_id=self.routes[sid]["route_id"], score=None)


class Prepared:
    def __init__(self, api, packet):
        self.api = api
        self.input_hash = digest(packet)
        packet = deepcopy(packet)
        if packet.get("schedules") != []:
            raise ValueError("Supply and schedules bind separately")
        self.context = api.finite.Context(packet)
        self.index = {row["date"]: i for i, row in enumerate(self.context.cal)}
        if len(self.context.rows) != len(self.context.ids) * len(self.context.cal):
            raise ValueError("Full explicit artificial calendar grid required")
        self.prepared_hash = self.binding()

    def binding(self):
        ctx = self.context
        rows = [[p, i, row] for (p, i), row in sorted(ctx.rows.items())]
        return digest(dict(index=self.index, rows=rows, calendar=ctx.cal, ids=ctx.ids,
                           snapshot=ctx.x["snapshot"], calendar_id=ctx.x["calendar_id"]))

    def schedule(self, schedules):
        out, seen = [], set()
        ctx = self.context
        for s in schedules:
            if set(s) not in ({"period_id", "observation_endpoint", "signal_at", "output_ids"},
                              {"period_id", "index", "signal_at", "output_ids"}):
                raise ValueError("Expected explicit date, decision clock and output IDs")
            i = self.index.get(s["observation_endpoint"]) if "observation_endpoint" in s else s["index"]
            if type(i) is not int or not 0 <= i < len(ctx.cal) or s["period_id"] != ctx.cal[i]["date"]:
                raise ValueError("Output key must use the date of the observed session")
            ids = s["output_ids"]
            if s["period_id"] in seen or not ids or len(set(ids)) != len(ids) or not set(ids) <= set(ctx.ids):
                raise ValueError("Invalid or repeated daily endpoint/ID selection")
            if self.api.finite.CLOCK(s["signal_at"]) < self.api.finite.CLOCK(ctx.cal[i]["ready_at"]):
                raise ValueError("Decision clock precedes observation readiness")
            seen.add(s["period_id"])
            out.append(dict(period_id=s["period_id"], index=i, signal_at=s["signal_at"], output_ids=list(ids)))
        if not out:
            raise ValueError("Explicit schedules required")
        return out
