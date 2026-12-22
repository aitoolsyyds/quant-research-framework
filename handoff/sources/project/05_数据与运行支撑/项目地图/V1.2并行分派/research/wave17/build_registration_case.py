"""Adapt the frozen, independently replayed AMTX evidence to the managed intake contract."""
from hashlib import sha256
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
SOURCE = HERE.parent/"wave16"
WAVE16_CASE = "5ba27b17a44e7a53b463bb5d461afaa8d6e65544e1e551e1a89099fca2714d0d"
WAVE16_RESULT = "a17aa95c417bcf5717cbdda50f4e6e1ba0251e84e944f262ded54f2377ee6534"
OUTPUT = HERE/"amtx_managed_case.json"


def require(ok, text):
    if not ok:
        raise ValueError(text)


def ref(path):
    return {"path":str(path.relative_to(PROJECT)), "sha256":sha256(path.read_bytes()).hexdigest()}


def load(entry):
    path = PROJECT/entry["path"]
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == entry["sha256"], "WAVE16_SOURCE_DIGEST_MISMATCH")
    return json.loads(raw)


def build():
    case_ref = {"path":str((SOURCE/"amtx_short_term_case.json").relative_to(PROJECT)), "sha256":WAVE16_CASE}
    result_ref = {"path":str((SOURCE/"RESULT.json").relative_to(PROJECT)), "sha256":WAVE16_RESULT}
    case, result = load(case_ref), load(result_ref)
    require(result["status"] == "PASS" and result["acceptance"]["case"] == case["card"]
            and result["acceptance"]["original_02"] == case["original_02"]
            and result["acceptance"]["managed_state"]["amtx_registration_status"] == "REJECTED",
            "WAVE16_ACCEPTANCE_BINDING_MISMATCH")
    sources_ref, capture_ref = (case[key] for key in ("evidence_manifest", "public_capture_manifest"))
    sources, captures = load(sources_ref), load(capture_ref)
    card, original, licensed = (case[key] for key in ("card", "original_02", "local_licensed_use"))
    require(card["case_review_ends_at"] >= original["scheduled_next_open"]
            and card["path"] == "short_term" and case["candidate_status"] == "REVIEW_ONLY_UNREGISTERED"
            and case["historical_project_ingestion"] is None
            and case["target_status"] == "NO_ANALYSIS_TARGET"
            and licensed["scope"] == "already_approved_local_historical_research", "WAVE16_SCOPE_MISMATCH")

    checks = [case_ref, result_ref, capture_ref]
    evidence = []
    for key, item in sources.items():
        source_file = item.get("local_name")
        if source_file is not None:
            observed = captures[source_file]
            require(observed["http_status"] == 200 and observed["local_file"] == source_file,
                    "LOCAL_OFFICIAL_SOURCE_EXPECTED")
            raw_ref = ref(SOURCE/source_file)
            require(raw_ref["sha256"] == observed["sha256"], "LOCAL_OFFICIAL_SOURCE_SHA_MISMATCH")
            checks.append(raw_ref)
        if item["available_at"] is not None:
            evidence.append({
                "id":key, "data":{**sources_ref, "url":item["url"], "published_at":item["published_at"],
                                  "available_at":item["available_at"], "effective_at":item["available_at"],
                                  "ingested_at":case["research_material_archived_at"], "clock_basis":item["basis"]},
            })
    require([r["id"] for r in evidence if r["id"] in case["historically_visible"]] == card["evidence_ids"]
            and set(case["explicitly_excluded_at_cutoff"]) == {"issuer_later_q2_result","fund_holdings_available_later"},
            "WAVE16_POINT_IN_TIME_BINDING_MISMATCH")
    return {
        "case_id":case["case_id"],"card":card,"research_material_archived_at":case["research_material_archived_at"],
        "contemporaneous_project_ingestion":None, "verified_analysis_dependencies":{},
        "originating_02_research_target":{
            "target_file":original["target"],"score_receipts":original["score_receipts"],
            "target_id":original["target_id"],"batch_id":original["batch_id"],"original_decision_at":original["decision_at"],
            "rank":original["rank"],"score":original["score"],"original_weight":original["original_weight"],
        },
        "license":{**licensed["record"],"permitted_scope":"existing_local_historical_research"},
        "archival_evidence":evidence,"bound_artifacts":checks,
        "public_evidence_status":{
            "issuer_preliminary_announcement":True,"official_reconstitution_schedule":True,
            "issuer_publication_clock":"date_only_conservative_next_new_york_midnight",
            "final_issuer_index_membership_at_cutoff":None,"passive_share_demand_at_cutoff":None,
            "excluded_at_decision":case["explicitly_excluded_at_cutoff"],
            "issuer_full_text_archived_locally":False,
        },
        "case_analysis_blockers":["MISSING_FINAL_ISSUER_INDEX_EVENT","MISSING_ATTRIBUTABLE_FLOW_EVIDENCE"],
    }


if __name__ == "__main__":
    normalized=json.dumps(build(),indent=2,ensure_ascii=False)+"\n"
    if sys.argv[1:] == ["freeze"]:
        with OUTPUT.open("x") as output:
            output.write(normalized)
        print(ref(OUTPUT)["sha256"])
    elif sys.argv[1:] == ["replay"]:
        print(normalized,end="")
    else:
        raise SystemExit("Choose freeze or replay")
