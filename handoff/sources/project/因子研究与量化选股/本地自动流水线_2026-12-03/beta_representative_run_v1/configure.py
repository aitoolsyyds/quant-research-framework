"""Bind the frozen checkpoint preview to an isolated representative deployment."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PIPE = HERE.parent
SOURCE = PIPE / "beta_autonomous_checkpoint_v2"
CORE = PIPE / "scheduler_v2"
REFERENCE = SOURCE / "delivery_manifest.json"
SUPERVISOR = PIPE / "validation/finite_handover_supervisor_v2"
REFERENCE_SHA = "7d51d721f5da39f1fe56a1cb92ea681495d16df9f433226fdf1f3b2bdbb5f663"
REP = ("beta.legacy-reference", "beta.tail.2021-01", "beta.representative-target")
GIB = 1 << 30
MIB = 1 << 20


def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())


def load(path):
    return json.loads(path.read_bytes())


def create(name, data):
    path = HERE / name
    with path.open("xb") as f:
        f.write(data)
    return pin(path)


def save(name, value):
    return create(name, (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))+"\n").encode())


def main():
    frozen = pin(REFERENCE)
    assert frozen["sha256"] == REFERENCE_SHA
    base = load(REFERENCE)["members"]
    for member in base.values():
        assert pin(Path(member["path"])) == member
    source = load(SOURCE / "activation_preview.json")
    full = load(SOURCE / "scheduler_preview_full.json")
    policy = load(SOURCE / "scheduler_preview_policy.json")
    refs = load(SOURCE / "PREVIEW_BINDINGS.json")["representative_inputs"]
    checked = load(SOURCE / "REPRESENTATIVE_PREFLIGHT.json")
    assert pin(Path(source["scope"]["path"])) == source["scope"] == checked["scope"]
    assert source["real_enabled"] is False and source["efficacy_authorized"] is False
    assert len(source["tasks"]) == len(full["tasks"]) == 126 and set(refs) == set(REP)
    assert not (HERE/"state").exists() and not (HERE/"outputs").exists()

    output = HERE / "outputs"
    activation_path = HERE / "activation.json"
    rename = {t["output"]: str(output / name) for name, t in source["tasks"].items()}
    for task in source["tasks"].values():
        task["output"] = rename[task["output"]]
        if "references" in task:
            task["references"] = [rename[path] for path in task["references"]]
    source["state_dir"] = str(HERE / "state")
    source["real_enabled"] = True
    activation = save(activation_path.name, source)
    for entry in policy["entries"]:
        entry["tail_regex"][1] = re.escape(str(activation_path))
        entry["tail_regex"][3] = re.escape(str(output)) + r"/beta\.[0-9a-z\-.]+"
    policy["state_dir"] = source["state_dir"]
    policy["output_roots"] = [str(output)]
    registry = save("policy.json", policy)

    full["scope"]["execution_disabled"] = False
    for task in full["tasks"]:
        name = task["id"]
        dest = source["tasks"][name]["output"]
        for key in ("command", "check_command"):
            task[key][5] = str(activation_path)
            task[key][7] = dest
        task["outputs"] = [dest]
        task["inputs"] = [activation if r["path"] == str(SOURCE / "activation_preview.json") else r
                          for r in task["inputs"]]
        if name in REP:
            # The first deployed run is exactly one source pass per phase, with no automatic retry.
            # Keep this spec in the 126-task expansion so these three task identities do not change.
            task["max_attempts"] = 1
    rep = deepcopy(full)
    rep["tasks"] = [t for t in full["tasks"] if t["id"] in REP]
    assert [t["id"] for t in rep["tasks"]] == list(REP)
    representative = save("representative.json", rep)
    expansion = save("expansion_126_plan.json", full)

    milestones = []
    paths = set()
    for task, count, size in zip(REP, (24,64,2), (22493034,3918581,861296), strict=True):
        observed = []
        for r in refs[task]:
            p = Path(r["path"])
            assert p.resolve() == p and p.is_file() and p not in paths
            stat = p.stat()
            assert stat.st_size == r["bytes"] and stat.st_mtime_ns == r.get("mtime_ns",stat.st_mtime_ns)
            paths.add(p)
            observed.append(dict(r, observed_stat=dict(dev=stat.st_dev, ino=stat.st_ino, size=stat.st_size,
                                                     mtime_ns=stat.st_mtime_ns, ctime_ns=stat.st_ctime_ns)))
        assert len(observed) == count and sum(x["bytes"] for x in observed) == size
        milestones.append(dict(task=task, files=observed, file_count=count, bytes_per_phase=size))
    budget = rep["resource_limits"]
    assert budget["production_slots"] == budget["comparison_slots"] == 1 and budget["memory_budget_bytes"] == 2*GIB
    assert budget["min_free_disk_bytes"] == 8*GIB
    assert all(x["rss_bytes"] == GIB and x["threads"]==2 and x["output_bytes"]==64*MIB for x in budget["classes"].values())
    assert all(t["timeout_seconds"]==1800 for t in rep["tasks"])
    current = load(PIPE / "runtime/state/status.json")["resources"]
    assert current["memory_budget_bytes"] == 9*GIB
    free = shutil.disk_usage(HERE).free
    # 3 maximum completed Beta outputs and 512 MiB concurrent fiscal-output allowance.
    disk_floor = 8*GIB + 3*64*MIB + 512*MIB
    assert free >= disk_floor
    prepared = sum(x["bytes_per_phase"] for x in milestones)
    assert prepared == 27272911 and len(paths)==90
    readset = save("READSET_PREFLIGHT.json",dict(milestones=milestones, unique_prepared_files=len(paths),
        body_opens=0, producer_bytes=prepared, independent_check_bytes=prepared, total_prepared_bytes=2*prepared,
        assumed_resources=dict(beta_bytes=2*GIB,fiscal_production_bytes=4*GIB,fiscal_comparison_bytes=2*GIB,
                               combined_bytes=8*GIB, global_ceiling_bytes=9*GIB),
        observed_fiscal_resources=current, disk_observed_free=free, deployment_minimum_free=disk_floor,
        one_attempt_per_phase=True, old_tail_math_rebuilt=False, official_months=192, official_target_keys=489677))
    plans = []
    for ref in (representative, expansion):
        argv = [sys.executable, "-B", "-u", str(CORE/"pipeline.py"),"--config",ref["path"],
                "--policy",registry["path"],"plan"]
        child = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd=HERE)
        stdout,stderr=child.communicate(timeout=45)
        assert child.returncode==0 and not stderr,(child.returncode,stderr.decode())
        plan=json.loads(stdout)
        assert plan["dry_run"] is True
        plan_pin=create(Path(ref["path"]).stem+"_dry.json",stdout)
        plans.append(dict(argv=argv,pid=child.pid,native_exit=child.returncode,plan=plan,output=plan_pin))
    small,large=(x["plan"] for x in plans)
    assert len(small["tasks"])==3 and len(large["tasks"])==126
    assert all(t in large["tasks"] for t in small["tasks"])
    evidence=save("PLAN_VERIFIED.json",dict(body_opens=0, same_identity_on_expansion=True,
        phases=[{k:v for k,v in x.items() if k!="plan"} for x in plans],
        representative_identities={x["id"]:x["identity"] for x in small["tasks"]}))
    assert not (HERE/"state").exists() and not (HERE/"outputs").exists()
    code=[pin(Path(sys.executable)),*(pin(CORE/name) for name in ("pipeline.py","contracts.py","processes.py","state.py")),
          pin(SUPERVISOR/"real_world.py"), pin(SUPERVISOR/"supervisor.py"),
          pin(PIPE/"validation/automatic_stage_acceptance_v1/evidence.py"),pin(HERE/"launch.py")]
    payload=save("DEPLOYMENT.json",dict(schema_version=1, status="CONFIGURED_NOT_STARTED",
        stage="calculation_correctness_only", efficacy_authorized=False, frozen_checkpoint=frozen,
        activation=activation, policy=registry, config=representative, expansion_plan=expansion,
        preflight=readset, native_plan=evidence, code=code))
    print(json.dumps(payload,ensure_ascii=False))


if __name__=="__main__":
    main()
