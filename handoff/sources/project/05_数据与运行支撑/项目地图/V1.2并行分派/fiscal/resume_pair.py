"""Retain the verified August buckets and finish the two-month isolated batch."""
import fcntl
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import run_pair as fiscal
from readback import load, pin, verified


PRIOR = fiscal.RUN
RUN = fiscal.WORK / f"{fiscal.SCOPE}.resume-002"
OUT = RUN / "output"
RECEIPT = "e85051cfdc144d92f7a2d85dbfc261d63a5e63593d90793c1814609f61bc3155"


def prior_spec(policy_pin):
    receipt = PRIOR / "interrupted_commits_sha256.json"
    assert pin(receipt)["sha256"] == RECEIPT
    source = PRIOR / "output"
    attempt = pin(source / "attempt.json")
    assert load(verified(attempt))["plan"] == policy_pin
    rows = load(receipt)["verified_commits"]
    assert [(row["period"], row["bucket"]) for row in rows] == [
        ("201708", bucket) for bucket in range(45)
    ]
    descriptors = []
    committed_bytes = 0
    for row in rows:
        ref = row["commit"]
        assert Path(ref["path"]) == source / "period=201708" / f"bucket={row['bucket']:02}" / "commit.json"
        commit = load(verified(ref))
        assert commit["keys"] == row["keys"]
        assert sorted(commit["files"].values(), key=lambda item: item["path"]) == sorted(
            row["members"], key=lambda item: item["path"])
        committed_bytes += ref["bytes"] + sum(member["bytes"] for member in row["members"])
        descriptors.append(ref)
    assert sum(row["keys"] for row in rows) == 265680
    return dict(directory=str(source), attempt=attempt, commits={"201708": descriptors},
                committed_bytes=committed_bytes)


def compute():
    import pyarrow as pa

    original, policy_pin, policy, context = fiscal.adapter()
    batch, old, runtime, plans, _, frozen = context(policy, fiscal.PERIODS, execution=True)
    prior = prior_spec(policy_pin)
    authority = (policy_pin, {"independent_ready": frozen["independent_ready"],
                             "prepared_passes": 1, "prior": prior}, policy_pin)
    clone = runtime.provider.d92.clone
    collect = clone(batch.collect_prior, HERE=PRIOR)
    execute = clone(batch.real, HERE=RUN, collect_prior=collect,
                    authorize=lambda *unused: authority)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    execute(SimpleNamespace(out=OUT), old, runtime, plans, None)
    result = load(OUT / "result.json")
    assert (result["keys"], result["prepared_objects"], result["prepared_bytes"]) == (
        fiscal.EXPECTED_KEYS, 709, 350760923)
    assert [(row["retained_buckets"], row["new_buckets"]) for row in result["months"].values()] == [
        (45, 19), (0, 64)]


class CommittedMonth:
    """Resolve both attempts by their canonical, committed bucket paths."""

    def __init__(self, refs):
        self.paths = {f"bucket={bucket:02}/commit.json": Path(ref["path"])
                      for bucket, ref in refs.items()}

    def __truediv__(self, relative):
        return self.paths[relative]


def check():
    _, policy_pin, policy, context = fiscal.adapter()
    from check_fiscal import comparator, compare_month

    result_ref = pin(OUT / "result.json")
    result = load(verified(result_ref))
    exit_ref = pin(RUN / "compute.exit.json")
    terminal = load(verified(exit_ref))
    assert terminal["exit_code"] == 0 and terminal["pid"] == load(OUT / "attempt.json")["pid"]
    retained = {index: ref for index, ref in enumerate(prior_spec(policy_pin)["commits"]["201708"])}
    _, _, _, _, _, frozen = context(policy, fiscal.PERIODS)
    kernel = comparator(policy)
    comparisons = {}
    for period in fiscal.PERIODS:
        refs = {row["bucket"]: row["commit"] for row in result["months"][period]["buckets"]}
        assert set(refs) == set(range(64))
        for bucket, ref in refs.items():
            if period == "201708" and bucket in retained:
                assert ref == retained[bucket]
            else:
                assert Path(ref["path"]) == OUT / f"period={period}" / f"bucket={bucket:02}" / "commit.json"
        comparisons[period] = compare_month(kernel, period, CommittedMonth(refs),
                                            frozen["calculation_plan"]["months"][period],
                                            frozen["independent_ready"][period], refs)
        fiscal.save(RUN / f"comparison-{period}.json", comparisons[period])
    assert sum(row["keys"] for row in comparisons.values()) == fiscal.EXPECTED_KEYS
    fiscal.save(RUN / "independent_comparison.json", dict(
        status="independent_check_passed", months=comparisons, at=fiscal.now(),
        producer_result=result_ref, compute_exit=exit_ref,
        comparator=policy["adapter_controls"]["fiscal_comparator"],
        retained_buckets=45, new_buckets=83, formal_promotion=False,
        original_compute_exit_known=False))


def run():
    with fiscal.LOCK.open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        evidence = fiscal.preflight()
        prior = prior_spec(evidence["policy"])
        RUN.mkdir()
        fiscal.save(RUN / "preflight.json", dict(evidence, resumed_commits=prior))
        env = os.environ.copy()
        env.update({key: "2" for key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS",
                                         "VECLIB_MAXIMUM_THREADS", "POLARS_MAX_THREADS")})
        env["TMPDIR"] = str(RUN)
        for phase in ("compute", "check"):
            argv = [fiscal.PYTHON, "-B", "-u", str(Path(__file__).resolve()), phase, str(lock.fileno())]
            with (RUN / f"{phase}.log").open("x", encoding="utf-8") as log:
                child = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT, env=env,
                                         pass_fds=(lock.fileno(),), stdin=subprocess.DEVNULL)
                fiscal.save(RUN / f"{phase}.launch.json", dict(pid=child.pid, argv=argv, at=fiscal.now()))
                print(f"{phase}: PID {child.pid}", flush=True)
                code = child.wait()
            fiscal.save(RUN / f"{phase}.exit.json", dict(pid=child.pid, exit_code=code, at=fiscal.now()))
            if code:
                return 1
    return 0


if __name__ == "__main__":
    assert __debug__
    match sys.argv[1:]:
        case ["run"]:
            sys.exit(run())
        case [phase, fd] if phase in {"compute", "check"}:
            lock_fd = int(fd)
            assert os.fstat(lock_fd).st_ino == fiscal.LOCK.stat().st_ino
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            {"compute": compute, "check": check}[phase]()
        case _:
            sys.exit("usage: resume_pair.py run")
