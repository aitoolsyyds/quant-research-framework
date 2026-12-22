"""Read back the existing independent oracle and bind the original 2014 native adapter."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import stat
import sys

HERE = Path(__file__).resolve().parent
PROJECT = next(root for root in HERE.parents if root.name == "量化研究")
FACTOR = PROJECT / "因子研究与量化选股"
LANES = HERE.parents[3]
GENERIC = FACTOR / "Goal接手推进_2026-12-03/technical_generic_scope_execution_v2"
ORIGINAL = GENERIC.parent / "technical_bucket44_remaining_years_v1/2012/adapter.py"
EXPECTED = FACTOR / "V1.2全量验收/tech265_00_2014_expected_isolated_003"
RECEIPT = HERE.parent / "bucket00_2014_expected_candidate/controller_exact_2014_B_run_003/RESULT.json"
AUTHORITY = FACTOR / "中控/新中控接手_2026-12-01/PRICE265首次真实验收方法与输入采用_v1.json"
NATIVE, YEAR, BUCKET, KEYS = 123136, "2014", 0, 79632
SCOPE = "tech265.00.2014.123136"
ISSUER = "REF_REDACTED"
MAX_OUTPUT = 64 << 20
FROZEN = {
    RECEIPT: "47c2566c08877b5e91c9923b4082aedade5176b46292b5b91208ca0e791c543c",
    GENERIC / "generic.py": "4475e6fe158aab7f005e3e779c4a4ff123c6e25a04867036ad2e2f820775e024",
    ORIGINAL: "067f70086b70ef38ea5e31cb9ea77319f68a5d6db60036ad9c8a2ae1c642c87f",
    GENERIC / "CARRIER_00.json": "41a43458ab7d7abce029ef17d156b1ee25fb02de4847f190078ae3039febf6be",
    AUTHORITY: "500671aa1168ad2b21e251d49d0fa144c84a1c1dd41af2367f3a4e9e082f1def",
}
LOCK = LANES / "v12-heavy.lock"


class Pending(ValueError):
    pass


def need(condition, name):
    if not condition:
        raise ValueError(name)


def read(path):
    return json.loads(path.read_bytes())


def wire(body):
    return json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def pin(path):
    need(path.is_absolute() and path.resolve() == path, "PIN_OUTSIDE_EXACT_PATH")
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


def exact(ref, path):
    need(ref == pin(path), "PIN_CHANGED:" + str(path))
    return read(path)


def save(path, value):
    with path.open("xb") as stream:
        stream.write(wire(value) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())
    return pin(path)


def regular(ref):
    path = Path(ref["path"])
    info = path.lstat()
    need(path.resolve() == path and path.is_relative_to(FACTOR) and stat.S_ISREG(info.st_mode)
         and info.st_size == ref["bytes"], "FROZEN_SOURCE_METADATA_CHANGED")
    return path


def expectation():
    fixed = {str(path): pin(path) for path in FROZEN}
    need(all(fixed[str(path)]["sha256"] == digest for path, digest in FROZEN.items()),
         "FROZEN_CODE_OR_EXPECTED_RECEIPT_DRIFT")
    accepted = exact(fixed[str(RECEIPT)], RECEIPT)
    actual = exact(accepted["actual_wait"], RECEIPT.with_name("WAIT.json"))
    launch = exact(actual["launch"], RECEIPT.with_name("LAUNCH.json"))
    need(accepted["status"] == "ACTUAL_00_2014_INDEPENDENT_EXPECTATION_READ_BACK"
         and accepted["preserved_prior_output_rows_matched"] == 60 and accepted["new_formal_credit"] == 0
         and actual["source"] == "ACTUAL_OWNER_SUBPROCESS_WAIT" and actual["scope"] == "tech265.00.2014"
         and type(actual["actual_exit"]) is int and actual["actual_exit"] == 0 and actual["reason"] is None
         and actual["pid"] == launch["pid"], "ACTUAL_INDEPENDENT_EXPECTATION_EXIT_REQUIRED")
    for key, name in (("stdout", "stdout.log"), ("stderr", "stderr.log")):
        need(actual[key] == pin(RECEIPT.with_name(name)), "INDEPENDENT_EXPECTATION_STREAM_DRIFT")
    result = exact(accepted["scoped_result"], EXPECTED / "SCOPED_RESULT.json")
    oracle = exact(accepted["original_expected"], EXPECTED / "EXPECTED_READY.json")
    need(result["original_expected"] == accepted["original_expected"] and result["production_started"] is False
         and result["formal_credit"] == 0 and oracle["year"] == YEAR and oracle["bucket"] == BUCKET
         and oracle["before_production"] is True and oracle["tolerance"] == {"abs": 1e-12, "rel": 1e-12}
         and oracle["ordered_dependencies"] == result["independent_dependencies"]
         and (len(oracle["expected_rows"]), len(oracle["stc_expected_rows"])) == (45, 15),
         "ORIGINAL_CONTRACT_OR_TOLERANCE_DRIFT")
    exact(oracle["ordered_dependencies"], EXPECTED / "ordered_sample_dependencies.json")
    ledger = exact(result["read_ledger"], EXPECTED / "read_ledger.json")
    original_grant = exact(result["role_authority"], HERE.parent /
        "bucket00_2014_expected_candidate/CONTROLLER_LOCAL_D74_ROLE_AUTHORITY_003.json")
    carrier = read(GENERIC / "CARRIER_00.json")
    parts = carrier["parts"]
    need(original_grant["role"] == "ORIGINAL_INDEPENDENT_EXPECTED_PREPRODUCTION_LOCAL_RESEARCH"
         and original_grant["allow_producer_A"] is False and original_grant["allowed_prepared_parts"] == parts
         and (len(parts), sum(ref["bytes"] for ref in parts)) == (12, 54817381)
         and ledger["producer_output_opens"] == ledger["raw_archive_opens"] == 0
         and ledger["quote_container_opens"] == 12
         and [{k: row[k] for k in ("path", "bytes", "sha256")} for row in ledger["events"]
              if row["role"] == "prepared_quote_part"] == parts, "ORIGINAL_EXPECTED_ROLE_OR_SOURCE_DRIFT")
    for ref in parts:
        regular(ref)
    plan = read(GENERIC / "PLAN.json")
    planned, = (row for row in plan["scopes"] if row["bucket"] == BUCKET and row["year"] == YEAR)
    canonical = Path(planned["write_path"])
    need(canonical == GENERIC / "scopes/bucket_00/2014" and planned["carrier_binding"] == fixed[str(GENERIC / "CARRIER_00.json")]
         and planned["keys"] == 3093640 and planned["sample_cases"] == 60, "EXACT_ORIGINAL_BUCKET_PLAN_CHANGED")
    need(not os.path.lexists(canonical), "ORIGINAL_CANONICAL_OWNER_PRESENT_REVIEW_BEFORE_NEW_CANDIDATE")

    source_scope = read(EXPECTED / "SCOPE_READY.json")
    target = exact(source_scope["targets"], EXPECTED / "TARGETS.json")
    spec = exact(source_scope["prespecified"], EXPECTED / "PRESPECIFIED_READY.json")
    days = target["targets"][str(NATIVE)]
    sample = [row for row in oracle["expected_rows"] + oracle["stc_expected_rows"]
              if row["key"][1] == f"SHARADAR:{NATIVE}"]
    expected_keys = {(day, factor) for day in ("2014-01-02", "2014-01-03", "2014-07-03")
                     for factor in ("EMA", "RSI", "SMA", "STC")}
    need(len(days) == 252 and days == sorted(set(days)) and min(map(int, target["targets"])) == NATIVE
         and hashlib.sha256(wire(days)).hexdigest() == "1f4526468e664d5e89295511313c1ac9254887ab1451a0b33d20a6e1d771da99"
         and (days[0], days[-1]) == ("2014-01-02", "2014-12-31") and 316 * len(days) == KEYS
         and source_scope["parts"] == parts and target["target_sha256"] == oracle["target_sha256"]
         and spec["target_sha256"] == oracle["target_sha256"] and oracle["prespecified"] == source_scope["prespecified"]
         and len(sample) == 12 and {(r["key"][0], r["key"][2].removeprefix("TALIB::")) for r in sample} == expected_keys
         and all(row["state"] == "FINITE" and row["key"][0] in days for row in sample), "NATIVE_FIXED_SCOPE_DRIFT")
    for key in ("native_index", "calendar", "census"):
        need(source_scope[key] == carrier[key], "CONTROL_CARRIER_CHANGED:" + key)
    need(source_scope["input_controls"] == carrier["input_controls"] and source_scope["prepared_bytes"] == 54817381,
         "PREPARED_CACHE_CONTRACT_CHANGED")
    index = exact(source_scope["native_index"], Path(carrier["native_index"]["path"]))
    windows = [row for row in index["observations"][str(NATIVE)]["windows"] if row["day_start"] <= days[-1]]
    part_hashes = {entry["path"]: entry["sha256"] for entry in parts}
    need(windows and all(part_hashes.get(row["path"]) == row["part_sha256"] for row in windows),
         "NATIVE_WINDOW_PREPARED_POINTER_DRIFT")
    refs = [fixed[str(path)] for path in FROZEN] + [pin(GENERIC / "PLAN.json"), accepted["actual_wait"], accepted["scoped_result"],
            accepted["original_expected"], result["independent_dependencies"], result["read_ledger"], result["role_authority"],
            pin(EXPECTED / "EXPECTED_RELEASE.json"), pin(EXPECTED / "SCOPE_READY.json"),
            source_scope["targets"], source_scope["prespecified"]]
    return {"scope": SCOPE, "controls": refs, "calendar": source_scope["calendar"], "d74": parts,
            "window_count": len(windows), "window_first": min(row["day_start"] for row in windows),
            "window_end": days[-1], "days": days, "component_keys": KEYS, "fixed_finite": 12,
            "tolerance": oracle["tolerance"], "source_scope": source_scope, "inherited_oracle": accepted["original_expected"]}


def original_adapter(owner):
    source = GENERIC / "generic.py"
    need(pin(source)["sha256"] == FROZEN[source] and pin(ORIGINAL)["sha256"] == FROZEN[ORIGINAL],
         "ORIGINAL_GENERIC_ADAPTER_CHANGED")
    spec = importlib.util.spec_from_file_location("_tech2014_exact_generic", source)
    g = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(g)
    adapter = g.bound("adapter", owner)
    basis = adapter.basis

    def bounded(native):
        need(type(native) is int and native == NATIVE, "EXACT_SINGLE_NATIVE_REQUIRED")
        args = basis(native)
        req = args[4]
        need((req["year"], req["bucket"], req["sources"], req["components"], req["component_keys"],
              req["chunk_days"], req["threads"], req["rss_cap"], req["disk_reserve"], req["output_cap"])
             == (YEAR, BUCKET, 265, 316, KEYS, 4, 2, 1 << 30, 8 << 30, 256 << 20),
             "ORIGINAL_A_B_CONTRACT_CHANGED")
        req["output_cap"] = MAX_OUTPUT
        return args

    adapter.basis = bounded
    return adapter


def bind_owner(owner, expected, authority):
    need(owner.resolve() == owner and owner.is_relative_to(HERE) and not owner.exists(), "FRESH_EXACT_OWNER_ONLY")
    owner.mkdir()
    targets = save(owner / "TARGETS.json", read(EXPECTED / "TARGETS.json"))
    spec = read(EXPECTED / "PRESPECIFIED_READY.json")
    prespecified = save(owner / "PRESPECIFIED_READY.json", spec | {"targets": targets})
    scope = save(owner / "SCOPE_READY.json", expected["source_scope"] | {"targets": targets, "prespecified": prespecified})
    oracle = owner / "EXPECTED_READY.json"
    with oracle.open("xb") as out:
        out.write(Path(expected["inherited_oracle"]["path"]).read_bytes())
    copied = pin(oracle)
    need((copied["bytes"], copied["sha256"]) ==
         (expected["inherited_oracle"]["bytes"], expected["inherited_oracle"]["sha256"]), "EXPECTED_COPY_DRIFT")
    return save(owner / "PRODUCTION_RELEASE.json", {
        "status": "EXACT_REAL_ORACLE_003_AND_CURRENT_EXPLICIT_PRODUCER_GRANT_BOUND",
        "original_expected": expected["inherited_oracle"], "scope": SCOPE, "effects": False,
        "pins": [*expected["controls"], targets, prespecified, scope, copied, authority],
    })


def install_role_guard(owner, expected, role, *, first=False):
    allowed_market = {Path(row["path"]) for row in expected["d74"]} if first and role == "compute" else set()
    public = {Path(expected["calendar"]["path"])} if role == "compute" else set()
    market_reads = []
    out = owner / "runs" / str(NATIVE)

    def guard(event, args):
        if event.startswith(("socket.", "fcntl.")) or event in {"subprocess.Popen", "os.fork", "os.system"}:
            raise PermissionError("ONLY_AUTHORIZED_LOCAL_NATIVE_PROCESS")
        if event in {"os.remove", "os.rmdir", "os.rename", "os.symlink", "os.link", "os.chmod", "os.mkdir"}:
            paths = args[:2] if event in {"os.rename", "os.link", "os.symlink"} else args[:1]
            need(role == "compute" and all(Path(os.fsdecode(path)).resolve().is_relative_to(out)
                 or Path(os.fsdecode(path)).resolve() == out.parent for path in paths), "NO_NATIVE_EXTERNAL_MUTATION")
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        flags = args[2] or 0
        if flags & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND):
            need((role == "compute" and path.is_relative_to(out)) or
                 (role == "check" and path == owner / f"CHECK_{NATIVE}.json"), "EXACT_ROLE_WRITE_ROOT")
        need(path != LOCK and not path.is_relative_to(FACTOR / "研究数据/Sharadar全历史_2026-12-01")
             and "dependency_windows" not in path.name, "NO_RAW_CONTROL_OR_SHARED_LOCK")
        data = path.suffix in {".parquet", ".npz", ".npy", ".csv", ".gz", ".zip", ".arrow", ".feather",
                               ".xlsx", ".pickle", ".pkl", ".duckdb", ".sqlite"}
        if data and path in allowed_market:
            market_reads.append(path)
        elif data:
            need(path in public or path.is_relative_to(out), "BODY_OUTSIDE_EXACT_ROLE_ALLOWLIST:" + str(path))

    sys.addaudithook(guard)
    return market_reads, allowed_market
