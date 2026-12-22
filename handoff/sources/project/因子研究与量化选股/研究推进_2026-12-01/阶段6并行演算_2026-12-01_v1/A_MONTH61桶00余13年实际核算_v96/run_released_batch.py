"""Bind the thirteen exact A96 releases and reuse the frozen A86 PTY scheduler."""
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
A92 = HERE.parent / "A_MONTH61通用富缓存与空历史修复_v92"
CTL = HERE.parents[2] / "中控/新中控接手_2026-12-01"
A86_SCHEDULER = HERE.parent / "A_MONTH61输入状态守卫与批次调度_v86/dispatch_bucket08.py"
A94 = HERE.parent / "A_MONTH61桶00余13年计划与事前抽样_v94"
INDEX = CTL / "A96桶00余13年实际演算放行索引_v1.json"
YEARS = sorted(set(range(2010, 2026)) - {2010, 2015, 2025})
PROFILE_YEAR = 2014


def inspect(path, expected):
    data = path.read_bytes()
    assert sha256(data).hexdigest() == expected, path
    return data


def main():
    scheduler = inspect(A86_SCHEDULER, "c901cf007cc0c9daa9972d3fa210754d16b09a4c8424aede7869fd426dfeef38")
    support = {"__file__": str(A86_SCHEDULER), "__name__": "_a93_pty_scheduler"}
    exec(compile(scheduler, str(A86_SCHEDULER), "exec"), support)
    templates = json.loads(inspect(A94 / "bucket00_remaining_13.json",
        "d68ae3e9928ef9d0a0456de82fd9aa4808d1326b1c32ec793453e52f16548281"))
    index_bytes = inspect(INDEX,"7b601ab6334eab931d44787f1624ae2386d45ca42ba0314b723e5e8ab9e540ed")
    index = json.loads(index_bytes)
    assert index["status"] == "A96_FULL13_REMAINING_BUCKET00_YEARS_RELEASED"
    assert index["max_parallel_processes"] == 2 and index["effect_authorized"] is False
    assert index["baseline_A92_unchanged"] is True and index["A95_candidate_not_deployed"] is True
    assert index["keys"] == 392596 and index["samples"] == 19032
    readsets = index["releases"]
    assert [x["year"] for x in readsets] == YEARS
    pins = {}

    def verify(path, digest, size=None):
        path = Path(path)
        if path not in pins:
            raw = inspect(path, digest)
            pins[path] = (digest, len(raw))
        actual_sha, actual_size = pins[path]
        assert actual_sha == digest and (size is None or size == actual_size), path

    jobs = []
    for row, template in zip(readsets, templates["years"], strict=True):
        year = row["year"]
        path = Path(row["path"])
        assert path.resolve() == path and path.parent == CTL
        release = json.loads(inspect(path, row["sha256"]))
        ready_sha = index["B84_expected_ready_sha256"]
        assert year == template["year"] and row["keys"] == template["expected_keys"]
        expected = dict(template["release_template"],real_factor_execution_released=True,
                        independent_expectations_sha256=ready_sha)
        assert all(release.get(key)==value for key,value in expected.items()), (year, "A92 scope drift")
        assert release["efficacy_started"] is False and release["stop_before_efficacy"] is True
        assert release["baseline_A92_cache_policy_unchanged"] is True
        verify(release["independent_expectations_path"], ready_sha)
        for binding in (release["batch_plan"],release["prepared_manifest"],*release["empty_history_unit_members"].values()):
            verify(binding["path"],binding["sha256"],binding["bytes"])
        for name,key in (("thinrunner.py","launcher_sha256"),("commit_guard.py","verifier_sha256"),
                         ("batch_axis.py","batch_axis_code_sha256"),("runtime_config.json","runtime_config_sha256")):
            verify(A92 / name,release[key])
        argv = list(template["argv_after_actual_release"])
        assert Path(argv[3]) == A92 / "thinrunner.py" and argv[-2:] == ["--release","<controller-scoped-release>"]
        argv[-1] = str(path)
        run_dir = Path(release["run_path"])
        assert run_dir == A92 / f"run_bucket00_{year}_a94" and not run_dir.exists(), run_dir
        profile = run_dir / "actual_input_formula_codec.pstats" if year == PROFILE_YEAR else None
        if profile is not None:
            assert release["profile_one_actual_year_allowed"] is True
            argv[3:3] = ["-m","cProfile","-o",str(profile)]
        jobs.append(dict(year=year,argv=argv,cwd=str(A92),release=str(path),release_sha256=row["sha256"],
                         profile=None if profile is None else str(profile),
                         env={**support["TWO_THREADS"],"A73_FIRST_YEAR_RELEASE_SHA256":row["sha256"]}))
    with (HERE/"started_jobs.json").open("x") as f:
        json.dump(dict(index_path=str(INDEX),index_sha256=sha256(index_bytes).hexdigest(),
                       expected_ready_sha256=index["B84_expected_ready_sha256"],jobs=jobs),f,ensure_ascii=False,indent=2)
        f.write("\n")
    result = support["dispatch"](jobs,HERE/"native")
    raise SystemExit(1 if any(row["exit"] for row in result["results"]) else 0)


if __name__=="__main__":
    main()
