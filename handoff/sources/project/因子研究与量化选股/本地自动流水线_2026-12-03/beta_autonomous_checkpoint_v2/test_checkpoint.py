"""Synthetic fixture tests for scheduler, shared references, and native process interruption."""
from contextlib import redirect_stdout
from datetime import date, datetime, timedelta, timezone
import gzip
import io
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import json
import os
import re
import signal
import sqlite3
import subprocess
import sys
import time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from adapter import (HERE, V1, Store, TransientRead, attempt_work, input_refs, original, packed, pin, read_references,
                     validate_target_row)
from checkpoint import create, digest, load

B = HERE.parent / "validation/beta_adapter_review_v1"
SCHEDULER = HERE.parent / "scheduler_v2/pipeline.py"


def put(p, data):
    create(p, packed(data))
    return pin(p)


def run(args, **kwargs):
    return subprocess.run([sys.executable, "-B", "-u", *map(str,args)], capture_output=True, text=True,
                          timeout=120, **kwargs)


def fail(call, message):
    try:
        call()
    except (OSError, ValueError) as err:
        assert message in str(err), (message, str(err))
        return str(err)
    raise AssertionError(f"did not fail: {message}")


def staged_fixture(root):
    fixed = load(V1 / "scope.json")
    months = [*fixed["market_old_months"], "2021-01", "2021-02"]
    dates = {m: [date.fromisoformat(m + "-01"), date.fromisoformat(m + "-27")] for m in months}
    days = [d for v in dates.values() for d in v]
    closes = {d: datetime(d.year, d.month, d.day, 21, tzinfo=timezone.utc) for d in days}
    month_clock = {m: closes[dates[n][0]] for m, n in zip(months, months[1:])}
    m = "2021-01"
    oldmonths = fixed["market_old_months"]
    calendar = root / "calendar.csv.gz"
    create(calendar, gzip.compress(("session_date,close\n" + "".join(f"{d},{closes[d].isoformat()}\n" for d in days)).encode(), mtime=0))
    newclocks = put(root / "new_clocks.json", dict(new_months={m: dict(reference_month_complete_at=month_clock[m].isoformat())}))
    schedule = put(root / "schedule.json", dict(months=[dict(period="202101", decision_at=(month_clock[m]+timedelta(seconds=1)).isoformat())]))
    natives = list(range(44,44 + 34*64,64))
    axis = root / "grid.npz"
    np.savez(axis, periods=np.array(["202101"]), ids=np.array(natives, dtype=np.int64),
             next_session_eligible=np.packbits(np.ones((1,34),dtype=np.uint8),axis=1,bitorder="little"))
    gap = put(root / "gaps.json",dict(keys=[dict(month=m,native=natives[-1])]))
    refs = {}
    history = []
    for i, month in enumerate(oldmonths):
        x = (i % 11 - 6)/64
        refs[month] = dict(status="FINITE_TEST_PINNED_TAIL", value=x, definition_version=fixed["project_version"],
                           reference_assumed_at=month_clock[month].isoformat(), actual_available_at=None, actual_published_at=None)
        if i >= 156:
            for j, n in enumerate(natives[:-1]):
                history.append(dict(permaticker=n,month=month,source_observed_month_row=True,
                    monthly_price_index_return_last_observed=x*2+0.125,monthly_return_status=0,endpoint_field_issue_mask=0,
                    assumed_available_at=month_clock[month],last_observed_date=dates[month][1],last_observed_closeadj=100.,
                    endpoint_typed_bucket_physical_ordinal=i*1000+j))
    old = root / "V16.parquet"
    pq.write_table(pa.Table.from_pylist(history), old)
    tail = put(root / "old-tail.json", refs)
    d0,d1,d2 = dates["2020-12"][1],*dates[m]
    observations = [dict(native=n,day=d1,month=m,closeadj=90.-j/2,issue_mask=0, model_at=closes[d2],
                  carrier_ordinal=j+11,prior_day=d0,prior_closeadj=100.,prior_issue_mask=0,prior_model_at=closes[d1],
                  prior_carrier_ordinal=j,actual_available_at=None,actual_published_at=None,
                  adjacent_XNAS_sessions=True,adjacent_observed_calendar_months=True) for j,n in enumerate(natives[:-1])]
    new = root / "202101.parquet"
    pq.write_table(pa.Table.from_pylist(observations), new)
    scope = dict(project_version=fixed["project_version"], calendar=pin(calendar), new_clocks=newclocks, target_schedule=schedule,
        market_inputs={m: dict(expected_rows=len(observations),parts=[dict(bucket=44,ref=pin(new))])},
        target_axis=pin(axis), target_counts={"44": {m: len(natives)}}, older_monthly={"44":pin(old)},
        new_monthly={"44":pin(new)}, market_new_months=[m], market_old_months=oldmonths,
        old_tail=[dict(values=tail,months=oldmonths)], gaps=gap, public_code=fixed["public_code"])
    return scope


def isolated_scheduler(root, scope):
    act_path = root/"activation.json"
    phases = ["beta.legacy-reference","beta.tail.2021-01","beta.representative-target"]
    out = root/"outputs"
    state = root/"state"
    tasks = {n: dict(kind=k, output=str(out/n), dependencies=[]) for n,k in zip(phases, ("legacy","tail","beta"), strict=True)}
    tasks[phases[1]]["month"] = "2021-01"
    tasks[phases[2]].update(bucket=44,months=["2021-01"],references=[tasks[n]["output"] for n in phases[:2]],
                           representative=True,dependencies=phases[:2])
    newcode=[pin(HERE/n) for n in ("adapter.py","checkpoint.py")]
    v1 = load(V1 / "activation_preview.json")
    version = dict(schema_version=1,stage="calculation_correctness_only",efficacy_authorized=False)
    activation = dict(version, origin="ARTIFICIAL",real_enabled=False,scope=put(root/"scope.json",scope),state_dir=str(state),
                      code=v1["code"]+newcode,tasks=tasks,project_version=scope["project_version"])
    ap = put(act_path, activation)
    prefix = [sys.executable,"-B","-u",str(HERE/"adapter.py")]
    policy = load(HERE/"scheduler_preview_policy.json")
    policy.update(state_dir=str(state),output_roots=[str(out)])
    for entry in policy["entries"]:
        entry["tail_regex"][1] = re.escape(str(act_path))
        entry["tail_regex"][3] = re.escape(str(out)) + r"/beta\.[0-9a-z\-.]+"
    config = load(HERE/"scheduler_preview_representative.json")
    for task in config["tasks"]:
        name = task["id"]
        path = tasks[name]["output"]
        task.update(command=[*prefix,"compute",str(act_path),name,path],
                    check_command=[*prefix,"check",str(act_path),name,path],inputs=[ap,activation["scope"]],
                    outputs=[path])
    policyfile, configfile = root/"policy.json", root/"config.json"
    put(policyfile, policy)
    put(configfile, config)
    process = subprocess.Popen([sys.executable,"-B","-u",str(SCHEDULER),"--config",str(configfile),"--policy",str(policyfile),"run"],
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    output, stderr = process.communicate(timeout=120)
    if process.returncode:
        print(output, file=sys.stderr)
        print(stderr, file=sys.stderr)
        for p in state.glob("attempts/*/*/*.log"):
            print(p.name, p.read_text()[-3000:], file=sys.stderr)
    assert process.returncode == 0, (output[-2000:],stderr)
    terminals = {}
    for phase in phases:
        for kind in ("compute","check"):
            e = load(state/"attempts"/phase/(kind+"-001")/"exit.json")
            assert e["pid"] == e["adapter_pid"] and e["native_exit"] == 0
            terminals[f"{phase}:{kind}"] = e["pid"]
    check = load(state/"attempts"/phases[2]/"check-001"/"receipt.json")
    assert check["observed"]["counts"]["structure"]["checked"] == check["observed"]["counts"]["numeric"]["checked"] == 34
    target = out / phases[2]
    manifest = load(target/"manifest.json")
    s = Store(target, manifest["bound"]["identity"], {"2021-01_000":[["2021-01", n] for n in range(44,44+34*64,64)]}, input_refs(scope,tasks[phases[2]]))
    for name in phases:
        p = out/name/"attempts"/"attempt-000001.jsonl"
        verify = sum(b"READ_VERIFIED" in line for line in p.read_bytes().splitlines())
        assert verify == (2 if name==phases[2] else 1)
    evidence = [e for e in s.events() if e["kind"]=="MONTHLY_INPUT_PREFLIGHT"]
    assert len(evidence)==1 and evidence[0]["census"]["december_seam_comparable_equal"]==33
    rows = s.read_unit("2021-01_000")[1]
    assert len(rows) == 34 and sum(r["value"] is not None for r in rows) == 33
    return activation, original.control(scope), terminals, rows, process.pid


def fixture_resume(root, args, stop):
    out = root/"checkpoint"
    src = root/"bytes.in"
    s = Store(out, {"fixture": "isolation"}, {"jan":[["jan",44]],"feb":[["feb",44]]}, [pin(src)])
    def work(previous, put):
        if "jan" not in previous or "feb" not in previous:
            budget = original.Budget([pin(src)])
            assert budget.read(pin(src)) == b"fixture only"
            budget.complete()
        for m in s.units:
            if m not in previous:
                put(m, [dict(month=m,permaticker=44)])
    def hook(name):
        if stop and name == "jan":
            (root/"published_before_journal").touch()
            time.sleep(120)
    attempt_work(s,args,"fresh" if args==1 else "checkpoint",work,hook)


def resume_test(root):
    root.mkdir()
    create(root/"bytes.in", b"fixture only")
    proc = subprocess.Popen([sys.executable,"-B","-u",__file__,"pause",str(root)])
    marker = root/"published_before_journal"
    try:
        for _ in range(300):
            if marker.exists():
                break
            if proc.poll() is not None:
                raise AssertionError(f"interrupted child already exited {proc.returncode}")
            time.sleep(.02)
        assert marker.is_file()
        os.kill(proc.pid, signal.SIGSTOP)
        assert proc.poll() is None
        # Kill only this fixture PID while stopped. Kernel wait supplies the actual terminal evidence.
        os.kill(proc.pid, signal.SIGKILL)
        interrupt_exit = proc.wait(timeout=10)
        assert interrupt_exit == -signal.SIGKILL
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    out = root/"checkpoint"
    assert not (out/"manifest.json").exists()
    jan = out/"units"/"jan"/"COMMIT.json"
    before = jan.read_bytes(), jan.stat().st_ino
    assert b"UNIT_COMMITTED" not in (out/"attempts"/"attempt-000001.jsonl").read_bytes()
    resume = run([__file__, "resume", root])
    assert resume.returncode == 0, resume.stderr
    assert before == (jan.read_bytes(), jan.stat().st_ino)
    ledger = (out/"attempts"/"attempt-000002.jsonl").read_bytes()
    assert ledger.count(b"READ_BEGIN") == 1 and ledger.count(b"READ_VERIFIED") == 1 and b'"committed":["jan"]' in ledger
    assert set(load(out/"manifest.json")["units"]) == {"jan","feb"}
    dup = run([__file__, "again", root])
    assert dup.returncode == 0 and not (out/"attempts"/"attempt-000003.jsonl").exists(), dup.stderr
    feb = out/"units"/"feb"/"payload.json"
    with feb.open("ab") as f:
        f.write(b" ")
    corrupt = run([__file__, "again", root])
    assert corrupt.returncode == 1 and "committed payload or scope drift" in corrupt.stderr
    feb.write_bytes(packed([dict(month="feb",permaticker=44)]))
    hidden = root/"lost-feb"
    feb.parent.rename(hidden)
    missing = run([__file__, "again", root])
    assert missing.returncode == 1 and "previously published unit missing" in missing.stderr
    hidden.rename(feb.parent)
    os.utime(root/"bytes.in", None)
    drift = run([__file__, "again", root])
    assert drift.returncode == 1 and "input stat changed" in drift.stderr
    return dict(interrupted_fixture_pid=proc.pid, native_signal_exit=interrupt_exit, native_resume_exit=resume.returncode,
                units_recomputed_on_resume=["feb"], confirmed_source_opens_across_attempts=2, duplicate_body_opens=0,
                corrupt_block_exit=corrupt.returncode, missing_block_exit=missing.returncode, source_drift_exit=drift.returncode)


def v1_replay(folder):
    sys.path.insert(0, str(B))
    import review_probe as probe
    scope = load(V1 / "scope.json")
    native, independent = original.math_modules(scope)
    with patch.object(probe, "HERE", folder):
        return probe.worker_control_counterexamples(scope, sys.modules["beta"], original, native, independent)


def guards(root, activation, scope, context, rows):
    target = activation["tasks"]["beta.representative-target"]
    act_sha = digest((root/"activation.json").read_bytes())
    v = dict(activation_sha256=act_sha)
    passed, _ = read_references(activation,target,v,context[2],root/"state",scope)
    assert len(passed) == 278
    synthetic = root/"incomplete"
    synthetic.mkdir()
    put(synthetic/"values.json", {"month":"2021-01","version":"BAD"})
    fail(lambda:read_references(activation,target|{"references":[str(synthetic)]},v,context[2],root/"state",scope),
         "reference lacks an atomic manifest")
    path = root/"outputs"/"beta.tail.2021-01"
    # Simulate a validly committed/accepted fixture row with a wrong wire version or modeled clock.
    for field, value in (("definition_version", "FORGED"),("reference_assumed_at","2099-01-01T00:00:00+00:00")):
        old = Store.read_unit
        def mutated(store, name):
            commit, data = old(store,name)
            return (commit,data|{field:value}) if store.path == path else (commit,data)
        with patch.object(Store,"read_unit",mutated):
            fail(lambda:read_references(activation,target,v,context[2],root/"state",scope), "version or modeled time")
    with sqlite3.connect(root/"state"/"pipeline.sqlite3") as db:
        db.execute("UPDATE tasks SET state='failed' WHERE id='beta.tail.2021-01'")
    fail(lambda:read_references(activation,target,v,context[2],root/"state",scope), "independently passed")
    row = rows[1]
    key = row["month"],row["permaticker"]
    for changes, message in [
        (dict(source_id="BAD"),"decision clock"),(dict(decision_at="1900-01-01T00:00:00+00:00"),"decision clock"),
        (dict(latest_required_assumed_at=None),"maximum dependency"),(dict(pairs=121),"pair count"),
        (dict(status="FINITE_UNKNOWN"),"native status")]:
        fail(lambda:validate_target_row(row|changes,key,scope["project_version"],context[2],context[3],False),message)
    fail(lambda:validate_target_row(row,key,scope["project_version"],context[2],context[3],True),"declared gap")
    return 10


def isolated_failure_test(root):
    root.mkdir()
    src = root/"source"
    create(src, b"only one monthly read")
    ref = pin(src)
    failed = Store(root/"bad_month", {"fixture":"bad"}, {"reference":None}, [ref])
    healthy = Store(root/"healthy_month", {"fixture":"healthy"}, {"reference":None}, [ref])
    def success(_previous, put):
        budget = original.Budget([ref])
        value = budget.read(ref).decode()
        assert budget.complete()["opens"] == 1
        put("reference", {"value":value})
    def interrupted(_previous, _put):
        budget = original.Budget([ref])
        budget.read(ref)
        raise TransientRead(11, "fixture interrupted after monthly input read")
    fail(lambda:attempt_work(failed,1,"fresh",interrupted),"fixture interrupted")
    attempt_work(healthy,1,"fresh",success)
    assert (healthy.path/"manifest.json").is_file() and not (failed.path/"manifest.json").exists()
    pending = failed.path/"units"/".reference.attempt-000001.pending"
    pending.mkdir()
    create(pending/"payload.json", b"incomplete")
    fail(lambda:attempt_work(failed,2,"checkpoint",interrupted),"fixture interrupted")
    assert len(tuple((failed.path/"quarantine").iterdir())) == 1
    fail(lambda:attempt_work(failed,3,"checkpoint",success),"source-bearing attempt cap exhausted")
    assert not (failed.path/"manifest.json").exists()
    assert sum(x["kind"]=="READ_VERIFIED" for x in failed.events()) == 2
    assert sum(x["kind"]=="READ_VERIFIED" for x in healthy.events()) == 1
    return dict(failed_month_attempts_with_reads=2, third_read_refused=True, quarantine=1,
                independent_market_month_committed=True)


def main():
    with TemporaryDirectory(prefix="fixture_",dir=HERE) as d:
        root = Path(d)
        old = v1_replay(root)
        scope = staged_fixture(root)
        activation, context, terminals, rows, scheduler = isolated_scheduler(root, scope)
        boundary_checks = guards(root,activation,scope,context,rows)
        recovery = resume_test(root/"recovery")
        isolated = isolated_failure_test(root/"isolation")
        print(json.dumps(dict(status="PASS_ARTIFICIAL", fixture_native_scheduler_pid=scheduler, native_phase_pids=terminals,
                market_fixture_rows=33, old_inherited_fixture_months=277, targets=34, finite=33, held=1,
                independent_targets=34, old_counterexamples=old, new_guard_checks=boundary_checks,
                recovery=recovery, failure_isolation=isolated, real_payload_reads=0, real_math=0, effectiveness=0, pid=os.getpid()),indent=2))


if __name__ == "__main__":
    if len(sys.argv)==1:
        main()
    else:
        cmd, root = sys.argv[1:]
        fixture_resume(Path(root), {"pause":1,"resume":2,"again":3}[cmd], cmd=="pause")
