"""Prepare a review-owned exact BRPA research admission without changing original 01 or 02."""

from difflib import unified_diff
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
LANES = SELECTION.parent
ROOT = LANES.parents[2]
PORTAL = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
SOURCE = PORTAL / "domains/historical_performance/research_registration.py"
SOURCE_SHA = "a8acf48fc914bc2965dffdddb2990614d41725669dbdf3555e1674d628cfb15f"
PROBE = SELECTION / "next_01_02_brpa_exact_handoff_candidate/probe.py"
ORIGINAL = SELECTION / "next_01_02_brpa_exact_handoff_candidate/run_004/RESULT.json"
ORIGINAL_SHA = "3325cd9448d1bde759c0127ccfed305a755a33929578586f2673b63a8040261f"
CASE_ID = "brpa-charter-extension-202104"
CARD_ID = "8b40c64609fadf7e04e8fec25ac62dbf3a6070109e7edf2aea1592553b81fa62"
TARGET_ID = "854f3cfa24b49ae1242ce310cb473f769efdef8cc6bac1fa2ad0f35e19659f55"
CASE = HERE / "BRPA_RESEARCH_CASE.json"
CANDIDATE = HERE / "research_registration_candidate.py"
BINDING = HERE / "CANDIDATE_BINDING.json"
sys.path[:0] = [str(PORTAL), str(LANES / "portal")]
from performance import document, instant


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def ref(path):
    return {"path": str(path.relative_to(ROOT)), "sha256": digest(path)}


def save(path, data):
    with path.open("x") as output:
        json.dump(data, output, ensure_ascii=False, indent=2)
        output.write("\n")


def original_replay(out):
    spec = spec_from_file_location("_brpa_existing_actual_replay", PROBE)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    envelope, judgment = module.primary_01(out)
    target, original02 = module.frozen_02()
    check(read(envelope)["card"]["card_id"] == CARD_ID and target["target_id"] == TARGET_ID
          and original02["valid_scores"] == 2252 and original02["content_equal"] is True,
          "EXACT_ORIGINAL_01_AND_02_REPLAY_REQUIRED")
    return judgment, target, original02


def case_bundle(judgment, target, replay):
    actual01 = LANES / "research/wave23/moderator_20261208_1424/brpa_envelope.json"
    public = LANES / "research/wave23/public_review.json"
    proof, = judgment["public_evidence"]
    old = read(ORIGINAL)
    issuer = judgment["card"]
    item = replay["seat"]
    clock = judgment["later_archive_clock"]
    historical = proof["historical_public_bound_utc"]
    check(digest(ORIGINAL) == ORIGINAL_SHA and issuer == read(actual01)["card"] == old["original_01"]["card"]
          and proof["local_sec_submission_member_sha256"] == old["original_01"]["public_evidence"][0]["local_sec_submission_member_sha256"]
          and proof["security_id"] == item["security_id"] == "SHARADAR:121393"
          and proof["old_cusip"] == "089482103" and instant(historical) < instant(issuer["decision_at"]) < instant(clock),
          "ORIGINAL_COMMON_SHARE_AND_CLOCK_MISMATCH")
    public_status = {"archive_scope": "historical_research_only", "security_id": item["security_id"],
                     "original_cusip": proof["old_cusip"], "issuer_accession": proof["accession"],
                     "edgar_acceptance_at": proof["accepted_at_utc"], "public_latest_bound_at": historical,
                     "historical_project_received_at": None, "licensed_executable_offer": None}
    terms = read(LANES / "research/wave14/mara_case.json")["license"]
    check(ref(ROOT / terms["path"])["sha256"] == terms["sha256"]
          and terms["permitted_scope"] == "existing_local_historical_research"
          and terms["executable_market_data_entitlement"] is None, "EXISTING_RESEARCH_ONLY_TERMS_CHANGED")
    target = target["target"]
    evidence = {"id": issuer["evidence_ids"][0], "data": {**ref(public), "published_at": None,
                 "available_at": historical, "effective_at": historical, "ingested_at": clock}}
    case = {"schema": "V1.2.01.brpa_exact_research_annotation.v1", "case_id": CASE_ID, "card": issuer,
            "identity": {"same_security": item["security_id"], "cusip": proof["old_cusip"], "listing_mic": "XNAS",
                         "native_card": ref(actual01), "historical_replay": ref(ORIGINAL)},
            "originating_02_research_target": {
                "target_id": TARGET_ID, "target_file": ref(SELECTION / "candidates/AssetGrowth-202104.json"),
                "score_receipts": ref(SELECTION / "candidates/receipts.json"), "batch_id": target["batch_id"],
                "original_decision_at": target["decision_at"], "rank": item["rank"], "score": item["score"],
                "original_weight": item["target_weight"]},
            "research_material_archived_at": clock, "contemporaneous_project_ingestion": None, "verified_analysis_dependencies": {},
            "archival_evidence": [evidence], "license": terms, "public_evidence_status": public_status}
    return case


BRIDGE = '''def brpa_score_identity(case, card):
    identity = case["identity"]
    original_card = json.loads(checked_bytes(identity["native_card"]))["card"]
    report = json.loads(checked_bytes(identity["historical_replay"]))
    reviewed = report["original_01"]
    proof, = reviewed["public_evidence"]
    seat = report["original_02_factor_target"]["seat"]
    require(case["schema"] == "V1.2.01.brpa_exact_research_annotation.v1"
            and case["case_id"] == BRPA_CASE_ID and case["license"]["executable_market_data_entitlement"] is None
            and card == original_card == reviewed["card"] and "licensed_score_security_id" not in card
            and card["instrument_id"] == proof["permanent_security_id"] == "SEC-CIK:0001719406:COMMON"
            and card["symbol"] == proof["symbol"] == "BRPA"
            and identity["same_security"] == reviewed["score_id"] == proof["security_id"] == seat["security_id"] == "SHARADAR:121393"
            and identity["cusip"] == proof["old_cusip"] == "089482103"
            and identity["listing_mic"] == proof["listing_mic"] == "XNAS"
            and instant(case["research_material_archived_at"]) == instant(reviewed["later_archive_clock"])
            and case["originating_02_research_target"]["target_id"] == report["original_02_factor_target"]["target_id"],
            "BRPA_EXACT_01_02_COMMON_SECURITY_BINDING_MISMATCH")
    return identity["same_security"]


'''


def adapt(original, binding):
    marker = "ANALYSIS_BLOCKERS = ("
    check(original.count(marker) == 1 and original.count("def verify_registration(") == 1,
          "EXACT_ORIGINAL_RESEARCH_MODULE_ANCHORS_REQUIRED")
    rel = str(CASE.relative_to(ROOT))
    original = original.replace(marker, f"BRPA_CASE_ID = {CASE_ID!r}\n"
                                f"CASE_BINDINGS[BRPA_CASE_ID] = ({rel!r}, {binding['case']['sha256']!r}, {binding['receipt_body_sha256']!r})\n"
                                + marker)
    original = original.replace("def verify_registration(", BRIDGE + "def verify_registration(")
    old = '    selected = [item for item in target["positions"] if item["security_id"] == card["licensed_score_security_id"]]'
    new = '    score_security_id = brpa_score_identity(case, card) if case_id == BRPA_CASE_ID else card["licensed_score_security_id"]\n' \
          '    selected = [item for item in target["positions"] if item["security_id"] == score_security_id]'
    previous = '"score_security_id": card["licensed_score_security_id"], "decision_at": card["decision_at"],'
    check(original.count(old) == original.count(previous) == 1, "EXACT_GENERIC_RECEIPT_PERMANENT_ID_ANCHORS_REQUIRED")
    return original.replace(old, new).replace(previous, '"score_security_id": score_security_id, "decision_at": card["decision_at"],')


def expectation(case, case_sha):
    from domains.historical_performance.research_registration import ANALYSIS_BLOCKERS

    card, original = (case[key] for key in ("card", "originating_02_research_target"))
    return {"schema": "v12-01-02-research-receipt/1", "receipt_id": document(["02", CARD_ID, TARGET_ID, case_sha])[1],
            "case_id": CASE_ID, "consumer": "02", "status": "RESEARCH_EVIDENCE_ACCEPTED",
            "scope": "historical_research_only", "research_attachment": "frozen_02_target_at_same_security_and_decision",
            "card_id": CARD_ID, "case_hash": case_sha, "symbol": "BRPA", "security_id": card["instrument_id"],
            "score_security_id": case["identity"]["same_security"], "decision_at": card["decision_at"],
            "original_02_target_id": TARGET_ID, "original_02_batch_id": original["batch_id"], "original_02_rank": original["rank"],
            "source_archived_at": case["research_material_archived_at"], "historical_project_ingestion_at": None,
            "analysis_eligibility": {"status": "NO_ANALYSIS_TARGET", "reasons": list(ANALYSIS_BLOCKERS)},
            "decision_effect": "none", "score_effect": "none", "target_effect": "none", "training_use": "none",
            "analysis_target": None, "order_target": None, "order_authorization": False,
            "public_evidence_status": case["public_evidence_status"]}


def main():
    check(digest(SOURCE) == SOURCE_SHA, "ORIGINAL_REGISTRATION_SOURCE_CHANGED")
    original = SOURCE.read_text()
    out = HERE / "prepared-native-replay"
    out.mkdir()
    judgment, target, native02 = original_replay(out)
    case = case_bundle(judgment, target, native02)
    save(CASE, case)
    body = expectation(case, digest(CASE))
    binding = {"case": ref(CASE), "receipt_body_sha256": document(body)[1], "expected_body": body,
               "original_module": ref(SOURCE), "original_01_and_02_machine_evidence": ref(ORIGINAL),
               "status": "BRPA_PRIVATE_RESEARCH_ANNOTATION_CANDIDATE_ONLY", "formal_authorization_created": False}
    adapted = adapt(original, binding)
    CANDIDATE.write_text(adapted)
    binding["candidate_module"] = ref(CANDIDATE)
    name = str(SOURCE.relative_to(ROOT))
    (HERE / "BRPA_RESEARCH_ANNOTATION.patch").write_text("".join(unified_diff(original.splitlines(keepends=True),
        adapted.splitlines(keepends=True), fromfile=f"a/{name}", tofile=f"b/{name}")))
    save(BINDING, binding)
    print(json.dumps(ref(BINDING), ensure_ascii=False))


if __name__ == "__main__":
    main()
