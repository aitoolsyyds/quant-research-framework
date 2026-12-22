"""Wave14 trajectory envelope on each original Wave17 annual function."""
from pathlib import Path
from types import FunctionType
from time import perf_counter, process_time
import inspect
import math
import struct
import sys

from shared import TECH, checked, need, pin, read, sha

# Reuse the reviewed format, exact scope verification, and route decoding.
sys.path.append(str(TECH / "wave14"))
from active_cache import ActiveCache
from phase_adapter import identity, try_restore

sys.path.append(str(TECH / "wave12"))
import trajectory_cache as codec
from support import KINDS, SOURCES


def closures(function):
    return dict(zip(function.__code__.co_freevars, function.__closure__ or (), strict=True))


def replace_closure(function, **replacements):
    cells = closures(function)
    need(replacements.keys() <= cells.keys(), "Exact original annual closure")
    for name, value in replacements.items():
        cells[name] = (lambda x: lambda: x)(value).__closure__[0]
    revised = FunctionType(function.__code__, function.__globals__, function.__name__,
                          function.__defaults__, tuple(cells.values()))
    revised.__kwdefaults__ = function.__kwdefaults__
    return revised


class Captured(Exception):
    pass


def prefix_records(pool, recalc, api, view, slots, visible, opens, provenance, app):
    # C131 directly exposes its adopted anchor callback. The NS2 wrapper
    # closes over the same C131 body with its own admitted anchor function.
    if "prefix_view" not in recalc.__globals__:
        recalc = closures(recalc)["fn"].cell_contents
    ns = recalc.__globals__
    raw_start = ns["boundary_anchor"](api, view, slots, visible, provenance)
    endpoint = app["observation_session"]
    active, state, _ = ns["prefix_view"](view, raw_start, endpoint)
    if state is not None:
        return {}
    need(app["quote_ready_at"] == app["qualification_asof_at"] == slots[-1]["ready_at"], "Original C131 clock")
    prepared = api.prepare(pool.scope.native, slots, visible, opens, provenance=provenance)
    address = f"SHARADAR:{pool.scope.native}"
    spec = api.engine.bind(prepared, [dict(period_id=endpoint, observation_endpoint=endpoint,
                                         signal_at=app["score_at"], output_ids=[address])], list(SOURCES.values()))
    schedule, = spec["schedules"]
    seed = prepared.index[active]
    records = {}
    previous_get = pool.get

    def capture(name, values, build):
        need(all(type(v) is float and math.isfinite(v) for v in values), "Typed finite B28 trajectory input")
        label = name[1] if name[0] == "ht" else "STC"
        need(label == scanned and name[2][3] == seed
             and len(values) == schedule["index"] - seed + 1, "Exact original route and seed geometry")
        data = struct.pack(f">{len(values)}d", *values)
        records[label] = dict(label=label, source=SOURCES[label], seed=active, seed_index=seed,
                              terminal_session=endpoint, terminal_index=schedule["index"], bars=len(values),
                              input_binary64_sha256=sha(data), scope=list(name[2]), score_at=app["score_at"])
        raise Captured(label)

    pool.get = capture
    try:
        with api.engine.public.session(), api.engine.recursive.isolated():
            for scanned in KINDS:
                prepared.context.reset(address, schedule)
                try:
                    api.engine.recursive.evaluate(api.engine.rec["records"][SOURCES[scanned]],
                                                  prepared.context, seed, api.engine.runtime)
                except Captured as event:
                    need(str(event) == scanned, "Exact requested captured route")
    finally:
        pool.get = previous_get
    return records


class HotTrajectory:
    def __init__(self, lane, cache_root, folder, done, count):
        self.lane = lane
        self.cache_root = cache_root
        self.folder = folder
        self.done = done
        self.count = count
        self.result = {}
        self.trajectory_builds = []

    def instrumented_run(self):
        fn = self.lane.cache_fn
        source = inspect.getsource(fn)
        # The sole instrumentation site is the first real missing endpoint.
        site = "                            rows.extend(batch.NativePrefix("
        need(source.count(site) == 1, "Original first-miss observer site")
        instrumented = source.replace(site,
            "                            if published == 0 and day == blk[-1]:\n"
            "                                OBSERVER(pool, api, recalc, view, slots, visible, opens_, provenance, apps[day])\n"
            + site, 1)
        globs = dict(fn.__globals__, OBSERVER=self.first_endpoint)
        exec(compile(instrumented, fn.__code__.co_filename + ":wave17_observe_first_endpoint", "exec"), globs)
        candidate = globs[fn.__name__]
        if self.lane.run is fn:
            return candidate
        return replace_closure(self.lane.run, fn=candidate)

    def anchor(self):
        offset = self.lane.offsets[0]
        path = self.folder / f"block_{offset:03d}" / "COMMIT.json"
        doc = read(path)
        need(doc["binding"] == self.lane.root["binding"] and doc["native"] == self.lane.native
             and doc["dates"] == self.lane.days[offset:offset + 4]
             and doc["keys"] == len(doc["dates"]) * 316 and len(doc["tables"]) == 7,
             "First actually committed native block is the only trajectory anchor")
        return dict(offset=offset, through=doc["dates"][-1], canonical=doc["canonical"],
                    commit_sha256=pin(path)["sha256"], native=self.lane.native)

    def first_endpoint(self, pool, api, recalc, view, slots, visible, opens, provenance, app):
        began = perf_counter()
        need(not self.result, "Exactly one cache observer call in a native phase")
        self.pool = pool
        req = self.lane.req
        named = api.engine.runtime.b["named"]
        kernels = {name: pin(checked(named[name])) for name in codec.ROLES}
        kernels.update(recursive=pin(Path(api.engine.recursive.__file__)),
                       finite=pin(Path(api.engine.finite.__file__)),
                       annual=self.lane.original_code,
                       original_reuse=pin(Path(self.lane.cache_fn.__globals__["MATCH"].candidate.__file__)),
                       cache_codec=pin(Path(codec.__file__)))
        self.store = ActiveCache(self.cache_root, identity(req, pool.scope, [pin(f) for f in self.lane.frames], kernels))
        self.records = prefix_records(pool, recalc, api, view, slots, visible, opens, provenance, app)
        self.result = dict(proof_s=perf_counter()-began, requested_endpoint=app["observation_session"],
                           endpoint_records=self.records, formulas=kernels)
        if self.done == 0:
            self.observe_builds(pool)
            self.result["status"] = "SEED_FIRST_NATIVE_COMPUTE"
            return
        prior = read(self.cache_root / "HANDOFF.json")
        end = app["observation_session"]
        frozen = prior.get("snapshot")
        if frozen is None or set(self.records) != set(KINDS):
            self.result.update(status="COLD_FALLBACK", reason="No supported sealed prefix for this endpoint",
                               snapshot=frozen, read_s=0)
            return
        anchor = self.anchor()
        need(prior["anchor"] == anchor and Path(frozen["path"]) == self.store.active, "Exact private handoff")
        clock = perf_counter()
        restored = try_restore(self.store, lambda a: a == anchor and a["through"] > end,
                               self.records, prior["seed"], pool, codec, expected_sha256=frozen["sha256"])
        self.result.update(restored, snapshot=frozen, read_s=perf_counter()-clock)

    def observe_builds(self, pool):
        original = pool.get

        def measured_get(name, values, build):
            if name[0] not in {"ht", "stc"}:
                return original(name, values, build)

            def measured_build():
                start = perf_counter()
                cpu = process_time()
                value = build()
                self.trajectory_builds.append(dict(route=name[1] if name[0] == "ht" else "STC",
                                                   bars=len(values), wall_s=perf_counter()-start,
                                                   cpu_s=process_time()-cpu))
                return value
            return original(name, values, measured_build)

        pool.get = measured_get

    def finish(self):
        from shared import write
        self.result["counts"] = dict(self.pool.counts)
        if self.done:
            if self.result["snapshot"] is not None:
                checked(self.result["snapshot"], self.store.active)
            self.result.update(export_s=0, atomic_write_s=0, written_bytes=0)
            return self.result
        self.cache_root.mkdir(exist_ok=True)
        anchor = self.anchor()
        self.result["actual_builds_inside_first_compute"] = self.trajectory_builds
        if set(self.records) != set(KINDS):
            self.result.update(status="NO_SEED_TRAJECTORY", snapshot=None, export_s=0, atomic_write_s=0, written_bytes=0)
        else:
            t = perf_counter()
            payload = codec.export(self.pool, {"records": self.records})
            packed, expanded = codec.pack(payload)
            export_s = perf_counter() - t
            t = perf_counter()
            publish = self.store.publish(anchor=anchor, verify_anchor=lambda v: v == self.anchor(),
                                         payload=packed, expanded_bytes=expanded)
            write_s = perf_counter() - t
            snapshot = pin(self.store.active)
            need(publish["changed"] and publish["written_bytes"] == snapshot["bytes"]
                 and not self.store.staged.exists(), "Actual first cache publication")
            self.result.update(status="SEALED", snapshot=snapshot, export_s=export_s, atomic_write_s=write_s,
                               written_bytes=snapshot["bytes"], expanded_bytes=expanded)
        write(self.cache_root / "HANDOFF.json", dict(snapshot=self.result["snapshot"], anchor=anchor, seed=self.records))
        return self.result
