from copy import deepcopy
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType
import ast
import json
import os
import resource
import sys

import pyarrow as pa
import pyarrow.parquet as pq

import projection

H = Path(__file__).resolve().parent
P = H.parent
G2 = P.parent / "阶段5顺序数据验收/G2_既有行情注册适配_v1"
A34 = P / "A_四ID决策资格单RG投影_v34/project.py"
A61 = projection.A61.parent
opens, checks, evidence = [], [], {}
pa.set_cpu_count(2)
pa.set_io_thread_count(2)


def load(path, expected):
    raw = path.read_bytes()
    assert sha256(raw).hexdigest() == expected
    module = ModuleType(path.stem)
    module.__file__ = str(path)
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


def verify(name, ok, ledger):
    assert ok, name
    checks.append(name)
    evidence[name] = deepcopy(ledger)


def failure(it, message):
    try:
        list(it)
    except ValueError as e:
        assert message in str(e), str(e)
    else:
        raise AssertionError("Expected supplied failure")


legacy = load(G2 / "legacy_stocks.py", "af4afce82773ddd106e4a821c215342ef8d65b713de5b70cad4bf2d69920c633")
ranges = load(A34, "d8f98a41919badd8addb47a4933b9c0c8b39bf5dde25c462888330546e87b17a")
raw = (G2 / "source_descriptor.json").read_bytes()
assert sha256(raw).hexdigest() == "4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674"
desc = json.loads(raw)
fixture_src = (A61 / "test_artificial.py").read_bytes()
manifest = json.loads((A61 / "delivery_manifest.json").read_bytes())
assert sha256(fixture_src).hexdigest() == next(r["sha256"] for r in manifest["files"] if r["path"] == "test_artificial.py")
tree = ast.parse(fixture_src)
selected = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in {"fixture", "fixture_group"}]
env = dict(pa=pa, pq=pq, date=date, datetime=datetime, timezone=timezone, deepcopy=deepcopy,
           COLUMNS=projection.COLUMNS, PRICE_FIELDS=projection.a61.PRICE_FIELDS, desc=desc)
exec(compile(ast.Module(body=selected, type_ignores=[]), "<verified-artificial-fixture-only>", "exec"), env)
allowed = set()


def audit(event, args):
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        p = Path(os.fsdecode(args[0])).resolve()
        if p.is_relative_to(P.parent.parent) and p.suffix in (".parquet", ".csv", ".gz", ".zip", ".npz"):
            if p not in allowed:
                raise AssertionError(f"Unexpected data open: {p}")
            opens.append(str(p))


sys.addaudithook(audit)
with TemporaryDirectory(dir=H) as tmp:
    path = (Path(tmp) / "ARTIFICIAL.parquet").resolve()
    allowed.add(path)
    plan, local = env["fixture"](path)
    ledger = {}

    def run(bound=plan, *, ids=(65,), start="2020-12-30", limits=None):
        caps = dict(footer=65536, body=65536, decoded=10, selected=10)
        caps.update(limits or {})
        return projection.iter_projection(bound, local, legacy, ranges, native_ids=ids,
                    start=start, end="2020-12-31", model_id=local["availability_model_id"],
                    as_of="2021-01-04T21:00:00Z", limits=caps, ledger=ledger, batch_size=1)

    def prior_success():
        assert len(list(run())) == 2 and ledger["complete"]

    prior_success()
    before = len(opens)
    pending = run()
    verify("prior success cleared synchronously before first next", ledger["complete"] is False
           and "files" not in ledger and "counts" not in ledger and len(opens) == before, ledger)
    next(pending)
    pending.close()
    verify("reused success ledger after one yield and close", ledger["complete"] is False
           and ledger["counts"]["selected"] == 1, ledger)

    prior_success()
    before = len(opens)
    it = run(start="2020-11-25")
    failure(it, "outside")
    verify("reused success ledger after invalid dates", ledger["complete"] is False
           and "counts" not in ledger and len(opens) == before, ledger)

    prior_success()
    failure(run(limits={"body": 0}), "PRE_READ_BYTE_CAP")
    verify("reused success ledger after byte cap", ledger["complete"] is False
           and ledger["counts"]["body"] == 0, ledger)

    prior_success()
    bad_plan = deepcopy(plan)
    bad_plan["physical_parts"][0]["row_groups"][0]["chunks"][0]["offset"] += 1
    failure(run(bad_plan), "column-range drift")
    verify("reused success ledger after footer drift", ledger["complete"] is False
           and ledger["counts"]["body"] == 0, ledger)

    prior_success()
    before = len(opens)
    empty = deepcopy(plan)
    empty["physical_parts"][0]["row_groups"] = []
    assert list(run(empty)) == []
    verify("empty plan completes without a file open", ledger["complete"] is True and
           ledger["empty_selection"] and ledger["counts"]["body"] == 0 and len(opens) == before, ledger)

    pending = run()
    pending.close()
    verify("unstarted close has no stale success or empty flag", ledger["complete"] is False
           and "empty_selection" not in ledger and "files" not in ledger, ledger)
    prior_success()
    verify("full exhaustion commits fresh counters", ledger["complete"] is True and
           ledger["counts"]["selected"] == 2 and not ledger.get("empty_selection"), ledger)

    abandoned = run()
    next(abandoned)
    new = run()
    active = ledger["run_id"]
    abandoned.close()
    verify("abandoned iterator cannot publish to a newer run", ledger == dict(run_id=active, complete=False), ledger)
    assert len(list(new)) == 2 and ledger["complete"]

rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
assert rss < 2**30
report = dict(PID=os.getpid(), status="PASS_ARTIFICIAL", checks=checks, scenario_ledgers=evidence,
              artificial_file_opens=len(opens), real_data_reads=0, peak_RSS_bytes=rss)
(H / "test_result.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
print("PASS A63", os.getpid(), len(checks), "checks", rss)
