"""Verify the routed research CLI in isolation using production's read-only inputs."""

from argparse import ArgumentParser
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile
import subprocess
import sys
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
PART = HERE.parents[3]
PROJECT = PART.parents[2]
RESEARCH = PART/"research"
PORTAL = PROJECT/"05_数据与运行支撑/Investment_OS_2.0"
CLOSE_STATE = PORTAL/"local/data_support"
NATIVE = RESEARCH/"real_handoff.py"
BASE_SHA = "7b3bdda11469cb644e3008e905eede041e95ac254519880bdb4d07b491db7657"
ROUTED_SHA = "da167e979790a1db9dd26bcdc8819f6e801531720f79d3b168f4f13db8a4bfc1"
V1_SHA = "304f7f94f7b68fe3650ee59762151766e28141f6214f04a3b05ec8bb0e440114"
V2_SHA = "7ee52ed322e2e3169a08f06c1c48b15aa14a0053c9e47d550ce8c6469b10fb63"
GOLD_V1 = RESEARCH/"wave32/moderator_canonical"
GOLD_V2 = HERE.parent/"run-moderator-001"
VERSION = "US_XNAS_COMMON_REVIEW_V"
CLI = """from pathlib import Path
import sys
source, native = map(Path, sys.argv[1:3])
sys.argv[:3] = [str(native)]
sys.path[:0] = [str(source.parent), str(native.parent)]
exec(compile(source.read_bytes(), str(native), 'exec'), {'__name__': '__main__', '__file__': str(native)})
"""
PORTAL_READ = """from pathlib import Path
from types import ModuleType
import json
import sys
source, native, database = map(Path, sys.argv[1:4])
sys.path[:0] = [str(source.parent), str(native.parent)]
research = ModuleType('real_handoff')
research.__file__ = str(native)
sys.modules[research.__name__] = research
exec(compile(source.read_bytes(), str(native), 'exec'), research.__dict__)
from domains.opportunities import store
cutoff = sys.argv[4]
before = '2026-12-08T07:09:44.924711Z'
after = '2026-12-08T07:09:44.924712Z'
def read(scope, known):
    return store.read_opportunities(database, scope=scope, as_of=cutoff, known_as_of=known)
print(json.dumps({'current': read('current', cutoff), 'historical': read('historical', cutoff),
                  'before_import': read('current', before), 'at_import': read('current', after),
                  'reconstructed_macy_cards': list(store.intake_real())}, ensure_ascii=False))
"""


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def run(output):
    assert sha(NATIVE) in {BASE_SHA, ROUTED_SHA}
    assert sha(RESEARCH/"current_common_stock.py") == V1_SHA
    assert sha(HERE/"current_common_stock_policy_v2.json") == V2_SHA
    actual_files = (NATIVE, RESEARCH/"current_common_stock.py", RESEARCH/"current_common_stock_policy.json",
                    PORTAL/"domains/opportunities/current_intake.py", PORTAL/"domains/opportunities/store.py",
                    PORTAL/"local/opportunities.sqlite3", CLOSE_STATE/"quote_batches.sqlite3")
    before = {str(path.relative_to(PROJECT)): sha(path) for path in actual_files}
    staged = output/"new"
    archived = output/"old"
    for directory in (staged, archived):
        directory.mkdir()
        copyfile(NATIVE, directory/NATIVE.name)
    archived_source, routed_source = archived/NATIVE.name, staged/NATIVE.name
    if sha(NATIVE) == BASE_SHA:
        target, mode = routed_source, "--forward"
    else:
        target, mode = archived_source, "--reverse"
    subprocess.run(["patch", "--silent", mode, "-i", str(HERE/"real_handoff.diff"), NATIVE.name],
                   cwd=target.parent, check=True)
    assert sha(archived_source) == BASE_SHA and sha(routed_source) == ROUTED_SHA
    for name in ("current_common_stock_rollover.py", "current_common_stock_policy_v2.json"):
        copyfile(HERE/name, staged/name)
    commands = []

    def invoke(label, args, *, expected=0, reason=None, cwd=PROJECT):
        argv = [sys.executable, "-B", *map(str, args)]
        result = subprocess.run(argv, cwd=cwd, capture_output=True, timeout=40, check=False)
        assert result.returncode == expected, (label, result.returncode, result.stderr[-1300:])
        if reason:
            assert reason.encode() in result.stderr+result.stdout
        commands.append({"label": label, "argv": argv if "-c" not in argv else argv[:2]+argv[4:],
                         "exit": result.returncode, "reason": reason,
                         "stdout_sha256": sha256(result.stdout).hexdigest()})
        return result.stdout

    def cli(label, *args, source=routed_source, **kwargs):
        return invoke(label, ("-c", CLI, source, NATIVE, *args), **kwargs)

    def judge(label, snapshot, route, version, **kwargs):
        return cli(label, "judge", snapshot, "--expected-sha256", read(snapshot)["snapshot_sha256"],
                   "--path", route, "--policy-id", VERSION+version, "--close-state", CLOSE_STATE, **kwargs)

    observed = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    policy = read(HERE/"current_common_stock_policy_v2.json")
    accepted = read(GOLD_V2/"RESULT.json")
    results = {}
    for case in policy["known_cases"].values():
        symbol = case["symbol"]
        packet = PROJECT/case["packet"]["path"]
        packet_data = read(packet)
        snapshot_v1 = PART/f"selection/wave26/{symbol}_native_05_snapshot.json"
        snapshot_v2 = GOLD_V2/f"{symbol}_05_REPLAY.json"
        calendar = packet_data["sessions"]
        now_in_ny = datetime.fromisoformat(observed).astimezone(ZoneInfo("America/New_York")).date().isoformat()
        outside_archive = not calendar[0]["date"] <= now_in_ny <= calendar[-1]["date"]
        read_cutoff = read(snapshot_v2)["as_of"] if outside_archive else observed
        latest_close = max(row["date"] for row in calendar
                           if datetime.fromisoformat(row["close_at"]) <= datetime.fromisoformat(read_cutoff))
        live = {}
        for label, cutoff in (("before_register", accepted["source_registered_minus_1us"]),
                              ("at_register", accepted["source_registered_at"]), ("actual_cutoff", read_cutoff)):
            path = output/f"{symbol}_{label}_05.json"
            path.write_bytes(cli(f"{symbol}_{label}_publish", "publish", packet,
                                 "--expected-sha256", packet_data["input_sha256"], "--as-of", cutoff, "--usage", "replay"))
            live[label] = path
        before_mark = json.loads(judge(f"{symbol}_before_mark", live["before_register"], "value", "2"))["card"]
        after_mark = json.loads(judge(f"{symbol}_at_mark", live["at_register"], "value", "2"))["card"]
        assert before_mark["close_reference"] is None
        assert after_mark["close_reference"]["use"] == "valuation_reference_only"
        assert after_mark["close_reference"]["mark_sha256"] == case["mark_binding"]["mark_sha256"]
        results[symbol] = {"mark_sha256": after_mark["close_reference"]["mark_sha256"], "checks": {},
                           "actual_evidence_cutoff": read_cutoff, "archived_cutoff_replayed": outside_archive,
                           "latest_session_closed_at_evidence_cutoff": latest_close}
        for route in ("value", "short_term"):
            v1_bytes = judge(f"{symbol}_{route}_v1", snapshot_v1, route, "1")
            assert v1_bytes == (GOLD_V1/f"{symbol}_{route}_current.json").read_bytes()
            frozen_v2 = json.loads(judge(f"{symbol}_{route}_v2_prior", snapshot_v2, route, "2"))
            assert frozen_v2 == read(GOLD_V2/f"{symbol}_01_{route.upper()}.json")
            v2_bytes = judge(f"{symbol}_{route}_v2_actual_cutoff", live["actual_cutoff"], route, "2")
            artifact = output/f"{symbol}_{route}_01_v2.json"
            artifact.write_bytes(v2_bytes)
            card = json.loads(v2_bytes)["card"]
            assert card["policy_sha256"] == V2_SHA
            expected_mark = after_mark["close_reference"] if latest_close == policy["mark_session"] else None
            assert card["close_reference"] == expected_mark
            assert card["decision"] == "insufficient_evidence" and card["execution_eligible"] is False
            assert all(card[key] is None for key in ("policy_approval", "buy_price_cap", "analysis_target", "order"))
            received = invoke(f"{symbol}_{route}_02", (PART/"selection/selection.py", "--judgment-card", artifact,
                              "--admission-id", "NO_LIVE_01_02_ADMISSION_EXISTS"), expected=2,
                              reason="ANNOTATION_OR_UNQUALIFIED_CARD")
            results[symbol]["checks"][route] = {"v1_byte_identical": True, "prior_v2_identical": True,
                "actual_cutoff_card": artifact.name, "actual_cutoff_card_sha256": sha(artifact), "02": json.loads(received)}

    judge("unknown_on_new_entry", snapshot_v2, "value", "999", expected=1,
          reason="CURRENT_01_POLICY_VERSION_UNSUPPORTED")
    judge("old_historical_unknown_v2_recreated", snapshot_v1, "value", "2", source=archived_source, expected=1,
          reason="CURRENT_01_POLICY_VERSION_UNSUPPORTED")
    judge("v2_before_bound_market_session", snapshot_v1, "value", "2", expected=1,
          reason="CURRENT_01_ROLLOVER_SESSION_NOT_REACHED")
    cli("v2_unbound_close_state", "judge", snapshot_v2, "--expected-sha256", read(snapshot_v2)["snapshot_sha256"],
        "--path", "value", "--policy-id", VERSION+"2", "--close-state", archived, expected=1,
        reason="CURRENT_01_ROLLOVER_REQUIRES_CANONICAL_05")

    portal_database = PORTAL/"local/opportunities.sqlite3"
    portal_reads = [invoke(label, ("-c", PORTAL_READ, src, NATIVE, portal_database, observed), cwd=PORTAL)
                    for label, src in (("old_portal_read", archived_source), ("routed_portal_read", routed_source))]
    assert portal_reads[0] == portal_reads[1]
    visible = json.loads(portal_reads[1])
    assert len(visible["current"]["items"]) == len(visible["at_import"]["items"]) == 4
    assert not visible["before_import"]["items"] and len(visible["reconstructed_macy_cards"]) == 5
    assert all(row["card"]["policy_version"] == 1 and row["card"]["close_reference"]["session_date"] == "2026-12-07"
               for row in visible["current"]["items"])
    assert all(sha(PROJECT/path) == digest for path, digest in before.items())
    (output/"RESULT.json").write_text(json.dumps({"status": "RESEARCH_ENTRY_V1_AND_REAL_V2_COMPATIBLE_PRIVATE",
        "at": observed, "old_entry_sha256": sha(archived_source), "routed_entry_sha256": sha(routed_source),
        "shared_artifacts_unchanged": before, "current_cards_identical": 4, "old_five_macy_rebuilds_identical": 5,
        "historical_view_items_identical": len(visible["historical"]["items"]),
        "portal_readback_sha256": sha256(portal_reads[1]).hexdigest(), "cards": results,
        "commands": commands, "new_formal_targets": 0, "new_orders": 0}, ensure_ascii=False, indent=2)+"\n")


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", help="Fresh run-* directory under this candidate")
    name = parser.parse_args().output
    if not name.startswith("run-") or Path(name).name != name:
        parser.error("output must be a new run-* directory name")
    output = HERE/name
    output.mkdir()
    run(output)
