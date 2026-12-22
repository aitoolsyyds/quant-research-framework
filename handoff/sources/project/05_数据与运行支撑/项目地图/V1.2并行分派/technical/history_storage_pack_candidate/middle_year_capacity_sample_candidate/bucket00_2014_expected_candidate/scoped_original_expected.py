"""Run only the original frozen 2014 bucket 00 independent reference."""

from hashlib import sha256
from datetime import datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
from inspect import getsource
import json
import os
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
PROJECT = next(path for path in HERE.parents if path.name == "量化研究")
FACTOR = PROJECT / "因子研究与量化选股"
GENERIC = FACTOR / "Goal接手推进_2026-12-03/technical_generic_scope_execution_v2"
SOURCE = GENERIC / "generic.py"
SOURCE_SHA = "4475e6fe158aab7f005e3e779c4a4ff123c6e25a04867036ad2e2f820775e024"
AUTHORIZED = HERE / "CONTROLLER_LOCAL_D74_ROLE_AUTHORITY_003.json"
GAP = HERE / "EXPECTED_REFUSAL.json"
OWNER = FACTOR / "V1.2全量验收/tech265_00_2014_expected_isolated_003"
SCOPE = "tech265.00.2014"
CHAT = "REF_REDACTED"


def need(condition, message):
    if not condition:
        raise ValueError(message)


def document(artifact):
    return json.loads(artifact.read_bytes())


def pin(artifact):
    raw = artifact.read_bytes()
    return {"path": str(artifact), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def verify_control(ref):
    artifact = Path(ref["path"])
    need(artifact.resolve() == artifact and artifact.is_relative_to(PROJECT) and pin(artifact) == ref,
         "Exact control moved: " + str(artifact))


def scoped_input():
    carrier_path = GENERIC / "CARRIER_00.json"
    carrier = document(carrier_path)
    gap = document(GAP)
    need(gap["status"] == "WAIT_EXACT_00_2014_TECH265_B_PREPRODUCTION_D74_INPUT_SCOPE_APPROVAL"
         and gap["scope"] == SCOPE and gap["market_body_opened"] is False,
         "Recorded refusal must remain intact")
    need(carrier["bucket"] == 0 and carrier["parts"] == gap["expected_contract"]["required_parts"]
         and (len(carrier["parts"]), carrier["prepared_bytes"]) == (12, 54817381),
         "Original D74 2014 role readset changed")
    scope_path = GENERIC.parent / "technical_remaining_buckets_scope_v1/bucket_00/2014/SCOPE.json"
    scope = document(scope_path)
    docs = {"carrier": pin(carrier_path), "original_refusal": pin(GAP), "scope": pin(scope_path),
            "delivered_historical": pin(FACTOR / "研究数据/Sharadar全历史_2026-12-01/FROZEN_DELIVERY.json"),
            "verified_historical_delivery": pin(FACTOR / "研究数据/Sharadar全历史_2026-12-01/controller_acceptance.json"),
            "d74_input_contract": carrier["input_contract"]}
    contract = document(Path(carrier["input_contract"]["path"]))
    need(contract["source"]["source_snapshot_id"] == "sharadar-full-history-2026-12-01-fixed-snapshot"
         and contract["base_only"] is True and contract["overlay_namespace_2_used"] is False,
         "D74 input contract is outside the local accepted snapshot")
    for ref in docs.values():
        verify_control(ref)
    calendar = carrier["calendar"]
    qual = scope["qualification_array"]
    for ref in (calendar, qual):
        verify_control(ref)
    return docs, carrier["parts"], (calendar, qual)


def isolated_bind(func, old, new):
    source = getsource(func)
    need(source.count(old) == 1, "Original isolated owner binding changed")
    namespace = vars(sys.modules[func.__module__]) | {"RUN_OWNER": OWNER}
    exec(compile(source.replace(old, new), str(SOURCE), "exec"), namespace)
    return namespace[func.__name__]


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "Use the original isolated project environment")
    need(sys.argv[1:] in (["probe"], ["run"]), "Use probe or run")
    docs, parts, public_controls = scoped_input()
    if sys.argv[1] == "probe":
        print(json.dumps({"status": "EXACT_HISTORICAL_LOCAL_INPUT_SCOPE_READ_BACK", "scope": SCOPE,
                          "docs": docs, "parts": parts, "public_controls": public_controls,
                          "market_body_opened": False}, ensure_ascii=False, indent=2))
        return 0
    need(os.environ.get("CODEX_THREAD_ID") == CHAT and AUTHORIZED.is_file()
         and AUTHORIZED.resolve() == AUTHORIZED and not OWNER.exists(), "Exact fresh original owner required")
    approval = document(AUTHORIZED)
    authorized_at = datetime.fromisoformat(approval["authorized_at"])
    expires_at = datetime.fromisoformat(approval["expires_at"])
    need(approval["controller_chat_id"] == CHAT and approval["scope"] == SCOPE
         and approval["role"] == "ORIGINAL_INDEPENDENT_EXPECTED_PREPRODUCTION_LOCAL_RESEARCH"
         and approval["authorized_owner"] == str(OWNER)
         and approval["docs"] == docs and approval["allowed_prepared_parts"] == parts
         and approval["allow_raw_archive"] is approval["allow_network"] is approval["allow_producer_A"] is False
         and approval["allow_formal_post"] is False and approval["fixed_samples"] == 60
         and authorized_at <= datetime.now(timezone.utc) < expires_at,
         "No exact original controller role grant for these twelve cases")
    source = approval["actual_user_goal_evidence"]
    native_lines = Path(source["path"]).read_bytes().splitlines()
    need(all(sha256(native_lines[row["line"] - 1]).hexdigest() == row["sha256"] for row in source["pins"]),
         "Actual user goal confirmation cannot be traced")
    allowed = {Path(row["path"]) for row in [*parts, *public_controls]}
    quote_parts = {Path(row["path"]) for row in parts}
    seen = set()

    def guard(event, args):
        if event.startswith(("socket.", "fcntl.")) or event in {"subprocess.Popen", "os.fork", "os.system"}:
            raise PermissionError("Only local independent calculation in the authorized scope")
        if event in {"os.remove", "os.rmdir", "os.rename", "os.symlink", "os.link", "os.chmod", "os.mkdir"}:
            path = Path(os.fsdecode(args[0])).resolve()
            need(path.is_relative_to(OWNER), "No changes outside the independent workspace: " + str(path))
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND):
            need(path.is_relative_to(OWNER), "No writes outside the independent workspace: " + str(path))
        if path.suffix in {".parquet", ".lock", ".npy", ".npz", ".zip", ".gz", ".csv", ".arrow"}:
            need(path in allowed, "Unapproved market body, archive, or production lock: " + str(path))
            if path in quote_parts:
                seen.add(path)

    sys.addaudithook(guard)
    os.nice(10)
    need(pin(SOURCE)["sha256"] == SOURCE_SHA, "Original generic code changed")
    source_spec = spec_from_file_location("_local_2014_expected_original", SOURCE)
    module = module_from_spec(source_spec)
    sys.modules[source_spec.name] = module
    source_spec.loader.exec_module(module)
    binder = isolated_bind(module.bind, "own=Path(item['write_path'])", "own=RUN_OWNER")
    verifier = isolated_bind(module.verify_binding, "Path(item['write_path'])==own", "RUN_OWNER==own")
    need(binder(0, "2014") == OWNER, "Original coordinate freeze was not isolated")
    bound = verifier(OWNER)
    need(bound["parts"] == parts and (bound["bucket"], bound["year"], bound["keys"]) == (0, "2014", 3093640),
         "Wrong original calendar, coordinate, or quote scope")
    with (OWNER / "EXACT_RUNTIME_AUTHORITY.json").open("x", encoding="utf-8") as out:
        json.dump({"approval": pin(AUTHORIZED), "scope": SCOPE, "parts": parts}, out, ensure_ascii=False, indent=2)
    original = module.bound("expected", OWNER)
    need(original.PROJECTED_STATUS == "FROZEN_INDEPENDENT_PRICE_EXPECTED_2014_BUCKET0",
         "Expected output is not the original frozen independent label")
    original.main()
    ready = document(OWNER / "EXPECTED_READY.json")
    report = document(OWNER / "read_ledger.json")
    need(ready["status"] == original.PROJECTED_STATUS and ready["before_production"] is True
         and len(ready["expected_rows"]) + len(ready["stc_expected_rows"]) == 60,
         "Actual original independent label or fixed sample count changed")
    need(ready["tolerance"] == sys.modules["oracle"].TOLERANCE == {"abs": 1e-12, "rel": 1e-12},
         "Original independent tolerance changed")
    observed = [{key: entry[key] for key in ("path", "bytes", "sha256")} for entry in report["events"]
                if entry["role"] == "prepared_quote_part"]
    need(report["raw_archive_opens"] == report["producer_output_opens"] == 0
         and report["quote_container_opens"] == len(parts) and report["quote_bytes"] == 54817381
         and observed == parts and seen == quote_parts, "Actual original market read ledger changed")
    proof = {"status": "ACTUAL_ORIGINAL_2014_00_60_FIXED_EXPECTATIONS_LOCAL_ONLY", "scope": SCOPE,
             "original_expected": pin(OWNER / "EXPECTED_READY.json"),
             "independent_dependencies": pin(OWNER / "ordered_sample_dependencies.json"),
             "read_ledger": pin(OWNER / "read_ledger.json"), "role_authority": pin(AUTHORIZED),
             "production_started": False, "formal_credit": 0}
    with (OWNER / "SCOPED_RESULT.json").open("x", encoding="utf-8") as out:
        json.dump(proof, out, ensure_ascii=False, indent=2)
        out.write("\n")
    print(json.dumps(proof, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, AssertionError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(75)
