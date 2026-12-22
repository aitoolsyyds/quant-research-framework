"""Checkpointed transport for the frozen V1 Beta calculator and independent kernels."""
from argparse import ArgumentParser
from collections import Counter, defaultdict
from contextlib import contextmanager
import errno
from pathlib import Path
from fractions import Fraction
from contextlib import closing
import json
import math
import os
import sys
import sqlite3

HERE = Path(__file__).resolve().parent
V1 = HERE.parent / "beta_autonomous_adapter_v1"
sys.path.insert(0, str(V1))

import worker as original
from beta import SOURCE, SOURCE_VERSION
from common import doc, pin
from worker import packed
from checkpoint import Store, create, digest, load, require, stat_identity, syncdir

CHUNK_KEYS = 64
MAX_SOURCE_ATTEMPTS = 2


def unit_plan(approved):
    return {
        f"{month}_{offset // CHUNK_KEYS:03d}": [[month, native] for native in ids[offset:offset + CHUNK_KEYS]]
        for month, ids in approved.items()
        for offset in range(0, len(ids), CHUNK_KEYS)
    }


def input_refs(scope, task):
    if task["kind"] == "legacy":
        return [p["values"] for p in scope["old_tail"]]
    if task["kind"] == "tail":
        return [p["ref"] for p in scope["market_inputs"][task["month"]]["parts"]]
    bucket = str(task["bucket"])
    return [scope["older_monthly"][bucket], scope["new_monthly"][bucket]]


class TransientRead(OSError):
    """A bounded retry is safe only for the known transient prepared-file errors below."""


class AuditedBudget(original.Budget):
    def __init__(self, refs, event, expected_stats):
        super().__init__(refs)
        self.event = event
        self.expected_stats = expected_stats

    def read(self, ref):
        path = Path(ref["path"])
        key = str(path)
        require(path.resolve() == path and self.refs.get(key) == ref and key not in self.opened and
                not any(part.startswith("dependency_windows") for part in path.parts), "exact prepared input only")
        current = stat_identity(path)
        require(self.expected_stats.get(key, current) == current and current[2] == ref["bytes"] and
                self.total + ref["bytes"] <= self.cap and current[3] == ref.get("mtime_ns", current[3]),
                "prepared source stat or byte cap")
        self.event("READ_BEGIN", path=key, stat=current, planned_payload_bytes=ref["bytes"])
        try:
            with path.open("rb") as f:
                raw = f.read(ref["bytes"])
        except OSError as e:
            if e.errno in (errno.EAGAIN, errno.EINTR, errno.ETIMEDOUT):
                raise TransientRead(e.errno, e.strerror) from e
            raise
        self.event("READ_RETURN", path=key, bytes=len(raw))
        require(len(raw) == ref["bytes"] and stat_identity(path) == current and digest(raw) == ref["sha256"],
                "prepared source same-buffer byte/hash drift")
        self.event("READ_VERIFIED", path=key, sha256=ref["sha256"], bytes=len(raw))
        self.opened[key] = len(raw)
        self.total += len(raw)
        return raw


@contextmanager
def recorded_reads(event, previous_stats):
    # V1 kernels resolve their Budget at call time. Each adapter process handles a single task.
    old = original.Budget
    original.Budget = lambda refs: AuditedBudget(refs, event, previous_stats)
    try:
        yield
    finally:
        original.Budget = old


def open_history(scope, context, bucket, pending, budget, event):
    """Same V1 source roles, loaded once for remaining target natives in this attempt."""
    pos, clocks, ref, _ = context
    old, new = input_refs(scope, {"kind": "beta", "bucket": bucket})
    last = max(m for m, _ in pending)
    securities = {n for _, n in pending}
    history = defaultdict(list)
    probe = Counter()
    dec = {}
    old_columns = [*original.V16COLS, "last_observed_date", "last_observed_closeadj"]
    for r in original.arrow(budget.read(old), old_columns):
        n = r["permaticker"]
        require(r["source_observed_month_row"] is True and r["month"] <= "2020-12" and n % 64 == bucket,
                "legacy observed monthly source-role boundary")
        probe["old_rows"] += 1
        if n in securities:
            probe["selected_old_rows"] += 1
            if r["month"] == "2020-12":
                require(n not in dec, "duplicate December V16 endpoint")
                dec[n] = r
            history[n].append(dict(month=r["month"],
                monthly_price_index_return_last_observed=r["monthly_price_index_return_last_observed"],
                monthly_return_status=r["monthly_return_status"], endpoint_field_issue_mask=r["endpoint_field_issue_mask"],
                assumed_available_at=r["assumed_available_at"], v16_bucket=bucket,
                v16_file_ordinal=r["endpoint_typed_bucket_physical_ordinal"], locator_lane="V16_OWNED_MONTHLY"))
    for r in original.arrow(budget.read(new), [*original.PAIR_COLUMNS, "adjacent_observed_calendar_months"]):
        n, month = r["native"], r["month"]
        require(n % 64 == bucket and month in scope["market_new_months"], "only observed new monthly rows")
        probe["new_rows"] += 1
        if n in securities and month <= last:
            probe["selected_new_rows"] += 1
            if month == "2021-01":
                endpoint = dec.get(n)
                if not endpoint or r["prior_day"] is None or r["prior_day"].isoformat()[:7] != "2020-12":
                    probe["december_seam_no_comparable_pair"] += 1
                elif (endpoint["last_observed_date"] is None or endpoint["last_observed_closeadj"] is None or
                        r["prior_closeadj"] is None or endpoint["assumed_available_at"] is None or r["prior_model_at"] is None):
                    probe["december_seam_indeterminate"] += 1
                else:
                    require(endpoint["last_observed_date"] == r["prior_day"] and
                            endpoint["last_observed_closeadj"] == r["prior_closeadj"] and
                            original.when(endpoint["assumed_available_at"]) == original.when(r["prior_model_at"]),
                            "December/January comparable closeadj, own endpoint or modeled clock disagrees")
                    probe["december_seam_comparable_equal"] += 1
            history[n].append(original.input_row(r, bucket, ref[month], pos, clocks, daily=False))
    for rows in history.values():
        rows.sort(key=lambda r: r["month"])
        require(len({r["month"] for r in rows}) == len(rows), "no duplicate target history positions")
    budget.complete()
    require(probe["old_rows"] == old.get("rows", probe["old_rows"]) and
            probe["new_rows"] == new.get("rows", probe["new_rows"]), "exact decoded carrier census")
    event("MONTHLY_INPUT_PREFLIGHT", census=dict(probe), actual_availability_known=False,
          requested_natives=len(securities), original_reads=0)
    return history


def compute_target(scope, context, native, independent, task, tails, store, previous, put):
    pending = {name: rows for name, rows in store.units.items() if name not in previous}
    if not pending:
        return
    bucket = task["bucket"]
    history = open_history(scope, context, bucket, [k for rows in pending.values() for k in rows],
                           original.Budget(input_refs(scope, task)), store.event)
    ref, decision = context[2:]
    gaps = {(x["month"], x["native"]) for x in doc(scope["gaps"])["keys"] if x["native"] % 64 == bucket}
    for name, keys in pending.items():
        values = []
        for month, n in keys:
            value = original.beta_point(native, independent, history[n], tails, ref, (month, n, decision[month]))
            if (month, n) in gaps:
                require(value["status"] == "HELD_NO_OBSERVED_TARGET_MONTH_IN_CARRIER" and value["value"] is None,
                        "preserved predeclared target gap")
            values.append(value)
        put(name, values)
        original.memory()


def accepted_reference(state, name, path, manifest_raw, expected_identity):
    require(state.resolve() == state and (state / "pipeline.sqlite3").is_file(), "scheduler state unavailable")
    with closing(sqlite3.connect((state / "pipeline.sqlite3").as_uri() + "?mode=ro", uri=True, timeout=10)) as db:
        row = db.execute("SELECT identity,state,receipt,result_identity,outputs,calculated FROM tasks WHERE id=?",
                         (name,)).fetchone()
    require(row is not None, "no scheduler record for reference")
    identity, status, receipt, result_identity, outputs, calc = row
    require(identity == expected_identity and status == "passed" and bool(result_identity) and
            json.loads(outputs) == [str(path)] and calc == 1, "reference lacks an independently passed scheduler record")
    check = Path(receipt)
    require(check.resolve() == check and check.parent.parent == state / "attempts" / name and
            check.name == "receipt.json" and check.parent.name.startswith("check-") and
            check.stat().st_size <= 1 << 20, "reference checker receipt location")
    raw = check.read_bytes()
    proof = json.loads(raw)
    wanted = pin(path / "manifest.json", manifest_raw)
    want_scope = dict(stage="calculation_correctness_only", family="BETA1", efficacy_authorized=False)
    require(proof["task_id"] == name and proof["task_identity"] == identity and proof["status"] == "passed" and
            proof["complete"] is True and proof["comparison"]["passed"] is True and proof["scope"] == want_scope and
            wanted in proof["artifacts"] and wanted in proof["observed"]["pins"], "reference receipt and manifest differ")
    return digest(raw)


def read_references(activation, task, versions, refs_clock, state, scope):
    tails, bindings = {}, {}
    for dependency in task.get("references", []):
        path = Path(dependency)
        require((path / "manifest.json").is_file(), "reference lacks an atomic manifest")
        manifest_raw = (path / "manifest.json").read_bytes()
        manifest = json.loads(manifest_raw)
        expected_name = path.name
        require(expected_name in activation["tasks"] and activation["tasks"][expected_name]["output"] == dependency,
                "shared source is a declared reference task")
        upstream = activation["tasks"][expected_name]
        require(upstream["kind"] in ("legacy", "tail") and manifest["bound"]["identity"]["task"] == expected_name and
                manifest["bound"]["identity"]["activation_sha256"] == versions["activation_sha256"] and
                manifest["stage"] == "calculation_correctness_only" and
                manifest["efficacy_authorized"] is False and set(manifest["units"]) == {"reference"},
                "reference task identity")
        reference_identity = manifest["bound"]["identity"]
        accepted_sha = accepted_reference(state, expected_name, path, manifest_raw, reference_identity["scheduler_identity"])
        s = Store(path, reference_identity, {"reference": None}, input_refs(scope, upstream))
        with s.claim(0, "check", writing=False) as verified:
            require((path / "manifest.json").read_bytes() == manifest_raw, "reference snapshot changed during check")
            commit, value = s.read_unit("reference")
            require(commit == verified["reference"] == manifest["units"]["reference"],
                    "actual reference buffer differs from independently checked commit")
        if upstream["kind"] == "tail":
            require(value["month"] == upstream["month"], "shared market month mismatch")
            value = {upstream["month"]: value}
        require(not value.keys() & tails.keys(), "nonoverlapping shared market reference")
        for m, r in value.items():
            require(original.when(r["reference_assumed_at"]) == refs_clock[m] and
                    r["definition_version"] == activation["project_version"], "market reference version or modeled time")
            require(("actual_available_at" not in r and "actual_published_at" not in r and upstream["kind"] == "legacy") or
                    r["actual_available_at"] is r["actual_published_at"] is None, "actual market timestamps must remain unknown")
        tails.update(value)
        bindings[dependency] = dict(manifest_sha256=digest(manifest_raw), receipt_sha256=accepted_sha)
    return tails, bindings


def attempt_work(store, attempt, mode, work, after_publish=None):
    with store.claim(attempt, mode) as audit:
        if (store.path / "manifest.json").exists():
            return
        previous_stats = {}
        attempts_with_reads = set()
        for path in store.journals():
            for line in path.read_bytes().splitlines(keepends=True):
                if not line.endswith(b"\n"):
                    break
                item = json.loads(line)
                if item["kind"] == "READ_BEGIN":
                    previous_stats[item["path"]] = item["stat"]
                    attempts_with_reads.add(path.name)
        if audit.keys() != store.units.keys():
            require(len(attempts_with_reads) < MAX_SOURCE_ATTEMPTS, "source-bearing attempt cap exhausted")
            with recorded_reads(store.event, previous_stats):
                def put(name, value):
                    audit[name] = store.add(name, value, after_publish)
                work(audit, put)
        store.finish(audit)


def validate_target_row(row, key, version, refs, decisions, gap):
    month, native = key
    status = row["status"]
    missing = status == "HELD_NO_OBSERVED_TARGET_MONTH_IN_CARRIER"
    finite = status == "FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT"
    observed, pairs = row["window_observed_rows"], row["pairs"]
    require(row["month"] == month and type(row["permaticker"]) is int and row["permaticker"] == native and
            row["definition_version"] == version and row["source_id"] == SOURCE and
            row["source_version"] == SOURCE_VERSION and row["unit"] == "PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE" and
            row["actual_available_at"] is row["actual_published_at"] is None and
            row["decision_at"] == decisions[month].isoformat(), "full target source, unit or decision clock")
    require(type(observed) is int and 0 <= observed <= 120 and (not gap or missing) and
            (pairs is None if missing else type(pairs) is int and 0 <= pairs <= observed and observed >= 1),
            "target observation, pair count or declared gap")
    require(refs[month] <= decisions[month] and
            row["latest_required_assumed_at"] == (None if missing else refs[month].isoformat()),
            "target maximum dependency clock")
    require((missing or status == "HELD_REQUIRED_OBSERVED_WINDOW_INPUT" or
             (status == "NATIVE_LT72_VALID_PAIRS" and pairs < 72) or
             (status in ("FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT","HELD_SINGULAR_SOURCE_PLUGIN_SEMANTICS") and pairs >= 72)),
            "unrecognized or inconsistent native status")
    if finite:
        require(type(row["value"]) is float and math.isfinite(row["value"]) and
                float(Fraction(row["exact_beta"])) == row["value"] and
                type(row["intercept"]) is float and math.isfinite(row["intercept"]), "finite Beta fields")
    else:
        require(row["value"] is None, "nonfinite target states must preserve NULL")


def check_result(scope, context, native, independent, task, tails, s):
    kind = task["kind"]
    if kind == "tail":
        expected, _ = original.market(scope, context, native, independent, task["month"], True)
        actual = s.read_unit("reference")[1]
        require(not original.diff_tail(expected, actual) and
                all(expected[k] == actual[k] for k in ("population_classes", "reference_assumed_at",
                                                      "month", "definition_version")), "independent market comparison")
        return 1, 1
    if kind == "legacy":
        expected, _ = original.legacy(scope, context)
        require(expected == s.read_unit("reference")[1], "old 277 pinned value/census comparison")
        return 277, 277
    rows = [r for unit in s.units for r in s.read_unit(unit)[1]]
    lookup = {(r["month"], r["permaticker"]): r for r in rows}
    gaps = {(g["month"], g["native"]) for g in doc(scope["gaps"])["keys"]}
    for key, row in lookup.items():
        validate_target_row(row, key, scope["project_version"], context[2], context[3], key in gaps)
    sample = set(lookup) if task["representative"] else {
        (m, n) for b, m, n in scope["comparison"]["sample_keys"] if b == task["bucket"] and m in task["months"]}
    expected, _ = original.target(scope, context, native, independent, task["bucket"], task["months"],
                                  tails, True, sample)
    require({(r["month"], r["permaticker"]) for r in expected} == sample and len(expected) == len(sample) and
            not any(original.diff_beta(r, lookup[r["month"], r["permaticker"]]) for r in expected),
            "independent prespecified target comparison")
    return len(lookup), len(expected)


def main():
    parser = ArgumentParser()
    parser.add_argument("phase", choices=("plan", "compute", "check"))
    parser.add_argument("activation", type=Path)
    parser.add_argument("name")
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    activation_raw = args.activation.read_bytes()
    activation = json.loads(activation_raw)
    task = activation["tasks"][args.name]
    require(args.out.resolve() == args.out and str(args.out) == task["output"], "one declared output path")
    if args.phase == "plan":
        print(json.dumps(dict(real_enabled=activation["real_enabled"], task=args.name, numeric_body_opens=0)))
        return
    synthetic = activation.get("origin") == "ARTIFICIAL"
    require((activation["real_enabled"] is True or synthetic) and activation["efficacy_authorized"] is False and
            activation["stage"] == "calculation_correctness_only", "candidate deployment is disabled")
    if synthetic:
        root = args.activation.parent
        require(root.parent == HERE and root.name.startswith("fixture_") and not activation["real_enabled"] and
                Path(activation["scope"]["path"]).is_relative_to(root) and args.out.is_relative_to(root) and
                Path(activation["state_dir"]).is_relative_to(root), "synthetic activation escaped its owned fixture")
    require(os.environ["PIPELINE_TASK_ID"] == args.name and
            all(pin(pinrow["path"]) == pinrow for pinrow in activation["code"]), "pinned scheduler and code")
    import pyarrow as pa
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    scope = doc(activation["scope"])
    if synthetic:
        operands = [scope[name] for name in ("calendar", "new_clocks", "target_schedule", "target_axis", "gaps")]
        operands.extend(input_refs(scope, task))
        require(all(Path(r["path"]).resolve() == Path(r["path"]) and Path(r["path"]).is_relative_to(root)
                    for r in operands), "synthetic activation cannot read real operands")
    context = original.control(scope)
    native, independent = original.math_modules(scope)
    kind = task["kind"]
    units = unit_plan(original.keys(scope, task["bucket"], task["months"])) if kind == "beta" else {"reference": None}
    versions = dict(activation_sha256=digest(activation_raw), task=args.name,
                    scheduler_identity=os.environ["PIPELINE_TASK_IDENTITY"])
    check_path = Path(os.environ["PIPELINE_RECEIPT"])
    root = Path(activation["state_dir"])
    require(check_path.parent.parent.parent.parent == root and check_path.parent.parent.name == args.name,
            "scheduler attempt is outside the bound state directory")
    tails, reference_bindings = read_references(activation, task, versions, context[2], root, scope)
    identity = dict(versions, references=reference_bindings)
    store = Store(args.out, identity, units, input_refs(scope, task))
    attempt = int(os.environ["PIPELINE_ATTEMPT"])
    mode = os.environ["PIPELINE_RUN_MODE"]
    if args.phase == "compute":
        args.out.parent.mkdir(exist_ok=True)
        def work(previous, put):
            if kind == "beta":
                compute_target(scope, context, native, independent, task, tails, store, previous, put)
            else:
                value, transport = (original.legacy(scope, context) if kind == "legacy" else
                            original.market(scope, context, native, independent, task["month"], False))
                store.event("REFERENCE_INPUT_PREFLIGHT", prepared_opens=transport["opens"],
                            prepared_bytes=transport["prepared_body_bytes"],
                            reference_months=len(value) if kind == "legacy" else 1,
                            original_reads=0, old_tail_recalculated=False)
                put("reference", value)
        attempt_work(store, attempt, mode, work)
        return
    check_ledger = Path(os.environ["PIPELINE_RECEIPT"]).with_name("checker_reads.jsonl")
    create(check_ledger, b"")
    def log(kind, **data):
        with check_ledger.open("ab") as f:
            f.write(packed(dict(kind=kind, **data)))
            f.flush()
            os.fsync(f.fileno())
    with store.claim(attempt, "check", writing=False), recorded_reads(log, {}):
        structure, numeric = check_result(scope, context, native, independent, task, tails, store)
    require(structure > 0 and numeric > 0, "nonempty exact and independent scope")
    output = pin(args.out / "manifest.json")
    ledger = pin(check_ledger)
    receipt = dict(schema_version=1, task_id=args.name, task_identity=identity["scheduler_identity"],
        attempt=attempt, run_mode=mode, status="passed", complete=True,
        scope=dict(stage="calculation_correctness_only", family="BETA1", efficacy_authorized=False),
        observed=dict(versions={"native": scope["project_version"]}, pins=[output, ledger], counts={
            "structure": dict(mode="full", checked=structure, expected=structure, differences=0),
            "numeric": dict(mode="prespecified_sample", checked=numeric, expected=numeric, differences=0)}),
        comparison=dict(mode="tolerance" if kind == "tail" else "exact", passed=True),
        limits=dict(peak_rss=original.memory(), arrow_cpu=pa.cpu_count(), arrow_io=pa.io_thread_count()),
        limitations=["fixed snapshot and modeled times"], artifacts=[output])
    dest = Path(os.environ["PIPELINE_RECEIPT"])
    pending = dest.with_name(dest.name + ".pending")
    create(pending, packed(receipt))
    pending.rename(dest)
    syncdir(dest.parent)


if __name__ == "__main__":
    try:
        main()
    except TransientRead as error:
        print(f"Prepared read interrupted: {error}", file=sys.stderr)
        raise SystemExit(75) from error
