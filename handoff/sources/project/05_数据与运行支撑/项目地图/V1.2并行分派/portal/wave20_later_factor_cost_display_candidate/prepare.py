"""Seal already verified Wave20 receipts and emit the two-file Portal proposal."""
from datetime import datetime, timezone
from decimal import Decimal
from difflib import unified_diff
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
ROOT = LANES.parents[2]
ENGINE = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
DOMAIN = ENGINE / "domains/historical_performance"
SOURCE = LANES / "selection/wave20_next_disjoint_window_candidate/run-002/RESULT.json"
SOURCE_SHA = "5358238cadd4d9ee8657f307373d1c6d61011aa73f516c4e7d04fd9fe654e3fc"
BASIS = {"data.py": "89b48f2257b1434cd703271f9a199aa1645c1f7225623dd33b784ef14898776f",
         "page.py": "97979f3be192d799c8e30ecf13cd2c463a6d1756d10df611a685b7d86d477c75"}
NAMES = ("Mom12m", "AssetGrowth")
BLEND = "blend:Mom12m+AssetGrowth"
SCOPE = ("202108", "202109", "202110")
SAME_POOL = "eligible_universe_equal_weight"
REASON = "ELIGIBLE_MEMBER_RETURN_MISSING"


def need(ok, message):
    if not ok:
        raise ValueError(message)


def pin(path):
    data = path.read_bytes()
    return {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def bound(ref):
    path = Path(ref["path"])
    need(path == path.resolve() and path.is_relative_to(ROOT) and pin(path) == ref, "ORIGINAL_READBACK_PIN_CHANGED")
    return json.loads(path.read_bytes())


def save(path, data):
    with path.open("x") as output:
        output.write(data)


def attach_once(source, marker, text):
    need(source.count(marker) == 1, "ORIGINAL_SOURCE_SITE_CHANGED:" + marker)
    return source.replace(marker, text)


def publication():
    ref = pin(SOURCE)
    need(ref["sha256"] == SOURCE_SHA, "WAVE20_LATER_RESULT_CHANGED")
    evidence = bound(ref)
    selection = bound(evidence["chosen_pre_return_policy"])
    selected = selection["selected"]
    need(evidence["status"] == "DISJOINT_ORIGINAL_02_03_04_REPLAYED_STRICT_EQUAL_POOL_REMAINS_UNRESOLVED"
         and selected["order"] == "44" and selection["one_boundary_shared"] is True
         and tuple(selected["score_months"].split("/")) == SCOPE and evidence["true_complete_equal_pool_return"] is None,
         "WAVE20_LATER_REPLAY_SCOPE_CHANGED")
    original = evidence["strict_original_04_and_strategy"]
    common = evidence["existing_fixed_design_comparison"]["candidate_private_accounts"]
    reports = {}
    times = [datetime.fromisoformat(evidence["at"]), datetime.fromtimestamp(SOURCE.stat().st_mtime, timezone.utc)]
    expected_clocks = [selected["from"], "2021-10-01T13:30:00+00:00", "2021-11-01T13:30:00+00:00", selected["to"]]
    for model, peer in [(model, "original") for model in NAMES] + [("Mom12m", "common"), (BLEND, "common")]:
        if peer == "original":
            data = original[model]
            report_ref = data["original_sources"]["04_report.json"]
            ledger_ref = data["original_sources"]["04_input.json"]
            expected_net, expected_fees = data["net_window_return_pct"], data["fees_usd"]
        else:
            data = common[model]
            need(data["status"] == "model_replayed", "WAVE20_COMMON_04_REPORT_NOT_VERIFIED")
            report_ref, ledger_ref = data["04_report"], data["04_input"]
            account = data["read_only_native_fee_and_nav_reconciliation"]
            expected_net, expected_fees = account["net_total_return_pct"], account["fees_usd"]
        ledger, report = bound(ledger_ref), bound(report_ref)
        need(report["currency"] == "USD" and report["cost_policy"] == "10_bps_one_way_rounded_per_fill_in_USD"
             and report["valuation_basis"] == "split_normalized_session_open"
             and all(Decimal(report[key]) == Decimal(expected)
                     for key, expected in (("net_return_pct", expected_net), ("fees", expected_fees)))
             and [row["as_of"] for row in ledger["valuations"]] == expected_clocks
             and report["event_upper_seq"] == ledger["valuations"][-1]["event_upper_seq"],
             "WAVE20_NATIVE_REPORT_OR_SAME_BOOK_CUTOFF_CHANGED")
        market = report["benchmarks"]["market"]
        need(market["status"] == "comparable"
             and Decimal(market["cumulative_net_return_pct"]) == Decimal(original["Mom12m"]["market_window_return_pct"]),
             "WAVE20_ORIGINAL_SEPARATE_MARKET_BENCHMARK_CHANGED")
        times.extend(datetime.fromisoformat(item["available_at"]) for item in ledger["valuations"])
        reports[f"{peer}:{model}"] = {"report": report_ref, "ledger": ledger_ref, "report_id": report["report_id"],
                                     "terminal_ledger_id": report["source_ledger_id"]}
    rejection = common["AssetGrowth"]
    gap, = rejection["precise_missing_seats"]
    records = bound(evidence["full_pool_refusal_and_seats"])
    original_same_pool = {}
    for period in SCOPE:
        ids = sorted(row["security_id"] for row in records[period]["unresolved"])
        counts = records[period]["counts"]
        need(len(ids) == len(set(ids)) == evidence["unknown_pool_slots"][period]
             and counts["frozen_mother_n"] == evidence["eligible_pool"][period]
             and all(original[model]["per_period"][period]["gate"]["reason"] == REASON
                     and original[model]["per_period"][period]["gate"]["missing_members"] == ids
                     for model in NAMES), "WAVE20_NATIVE_SAME_POOL_REFUSAL_CHANGED")
        original_same_pool[period] = {"eligible": counts["frozen_mother_n"], "missing": len(ids)}
    name, = [item["membership_ticker"] for item in records[gap["score_month"]]["unresolved"]
             if item["security_id"] == gap["security_id"]]
    need(rejection["status"] == "rejected" and rejection["original_native_reason"] == "LABEL_STATUS:action_unresolved:SHARADAR:199018"
         and gap["security_id"] == "SHARADAR:199018" and name == "TLGT"
         and gap["frozen_label"] == "action_unresolved"
         and gap["open_proof"] == ["POSITIVE_FROZEN_DAILY_OPEN", "NO_FROZEN_EXACT_OPEN_ROW"]
         and gap["model_open_clocks"] == expected_clocks[1:3], "WAVE20_ORIGINAL_COMMON_ASSETGROWTH_REFUSAL_CHANGED")
    at = datetime.now(timezone.utc)
    need(at >= max(times), "WAVE20_PORTAL_RECORDING_BEFORE_PROOF_AVAILABILITY")
    return {"schema": "portal.04.wave20_window44_projection.v1", "recorded_at": at.isoformat(),
            "source_not_after": max(times).isoformat(), "window_order": 44,
            "scope": "historical_research_only", "result": ref, "choice": evidence["chosen_pre_return_policy"],
            "receipts": reports, "same_pool": original_same_pool, "common_rejected_security": name,
            "canonical_state_written": False}


DATA = '''

def later_factor_cost_comparison(as_of):
    raw = LATER_COST_RECEIPT.read_bytes()
    require(sha256(raw).hexdigest() == LATER_COST_RECEIPT_SHA, "LATER_COST_RECEIPT_CHANGED")
    receipt = json.loads(raw)
    require(receipt["schema"] == "portal.04.wave20_window44_projection.v1"
            and receipt["window_order"] == 44 and receipt["scope"] == HISTORICAL
            and instant(receipt["source_not_after"]) <= instant(receipt["recorded_at"]),
            "LATER_COST_RECEIPT_SCOPE_CHANGED")
    if instant(as_of) < instant(receipt["recorded_at"]):
        return None
    ref = receipt["result"]
    source = LATER_COST_SOURCE.read_bytes()
    require(LATER_COST_SOURCE == Path(ref["path"]) and sha256(source).hexdigest() == ref["sha256"],
            "LATER_COST_RESEARCH_RESULT_CHANGED")
    choice = receipt["choice"]
    original_choice = LATER_COST_SOURCE.parents[1] / "SCOPE_SELECTION.json"
    raw_choice = original_choice.read_bytes()
    require(original_choice == Path(choice["path"]) and sha256(raw_choice).hexdigest() == choice["sha256"],
            "LATER_COST_CHOICE_CHANGED")
    span = json.loads(raw_choice)["selected"]
    evidence = json.loads(source)
    archived = evidence["strict_original_04_and_strategy"]
    design = evidence["existing_fixed_design_comparison"]
    common = design["candidate_private_accounts"]
    market_zone = ZoneInfo("America/New_York")
    dates = [instant(span[key]).astimezone(market_zone).date().isoformat() for key in ("from", "to")]
    return {
        "recorded_at": receipt["recorded_at"], "dates": dates,
        "original": [{"model": model, "net": archived[model]["net_window_return_pct"], "fees": archived[model]["fees_usd"]}
                     for model in FACTOR_COST_MODELS[:2]],
        "common": [{"model": model, "net": common[model]["read_only_native_fee_and_nav_reconciliation"]["net_total_return_pct"],
                    "fees": common[model]["read_only_native_fee_and_nav_reconciliation"]["fees_usd"]}
                   for model in (FACTOR_COST_MODELS[0], FACTOR_COST_MODELS[2])],
        "common_rejection": receipt["common_rejected_security"],
        "blend_minus_mom12m_pp": design["blend_minus_each_comparable_single_net_pp"]["Mom12m"],
        "market": archived["Mom12m"]["market_window_return_pct"], "same_pool": receipt["same_pool"],
    }
'''

PAGE = '''

def later_factor_cost_card(as_of):
    try:
        result = later_factor_cost_comparison(as_of)
    except (OSError, KeyError, TypeError, ValueError):
        return card("后续窗口扣费对照", '<p class="history-body">研究回执暂不可核对。</p>', "later-factor-cost-comparison")
    if result is None:
        return ""
    model_names = {"Mom12m": "Mom12m", "AssetGrowth": "AssetGrowth", "blend:Mom12m+AssetGrowth": "50/50 分数混合"}
    rows = []
    for scope, models in (("原冻结策略", result["original"]), ("共同评分", result["common"])):
        rows.extend((scope, model_names[row["model"]], decimal_percent(row["net"]), row["fees"]) for row in models)
    rows.append(("共同评分", "AssetGrowth", "未能重放", "—"))
    missing = "、".join(f"{month[:4]}-{month[4:]} 为 {counts['missing']} / {counts['eligible']} 席"
                       for month, counts in result["same_pool"].items())
    start, end = result["dates"]
    inner = (f'<div class="history-body"><p>{escape(start)} 至 {escape(end)}，纽约开盘至开盘，单边 10 基点。</p>'
             + table(("评分口径", "模型", "净收益", "费用（USD）"), rows)
             + f'<p>共同评分混合的净收益比 Mom12m 低 {abs(Decimal(result["blend_minus_mom12m_pp"])):.3f} 个百分点。'
             + f'共同评分的 AssetGrowth 仍缺 {escape(result["common_rejection"])} 的退出开盘与企业行动依据。'
               '共同评分只比较同时有两类分数的证券。</p>'
             + f'<p>同期独立市场基准 SPY {decimal_percent(result["market"])}。'
             + f'同池等权收益暂不可用。未决席次按评分月为 {escape(missing)}。</p>'
             + '<p>研究回执时间 ' + time_text(result["recorded_at"]) + '</p></div>')
    return card("后续窗口扣费对照", inner, "later-factor-cost-comparison")
'''


def main():
    receipt_path = HERE / "PUBLICATION.json"
    need(not receipt_path.exists(), "PRESERVE_EXISTING_EXACT_PUBLICATION")
    originals = {name: (DOMAIN / name).read_text() for name in BASIS}
    need(all(pin(DOMAIN / name)["sha256"] == digest for name, digest in BASIS.items()), "ORIGINAL_PORTAL_MODULES_DRIFTED")
    release = publication()
    save(receipt_path, json.dumps(release, ensure_ascii=False, indent=2) + "\n")
    path = str(receipt_path.relative_to(ROOT / "05_数据与运行支撑/项目地图"))
    source_path = str(SOURCE.relative_to(ROOT / "05_数据与运行支撑/项目地图"))
    constants = (f"LATER_COST_RECEIPT = MAP / {path!r}\n"
                 f"LATER_COST_RECEIPT_SHA = {pin(receipt_path)['sha256']!r}\n"
                 f"LATER_COST_SOURCE = MAP / {source_path!r}\n")
    data = attach_once(originals["data.py"], "REPORT_FIELDS = (", constants + "REPORT_FIELDS = (")
    data = attach_once(data, "\n\n@dataclass(frozen=True)\nclass Entry:", DATA + "\n\n@dataclass(frozen=True)\nclass Entry:")
    page = attach_once(originals["page.py"], "from .data import DEFAULT_WINDOW, factor_cost_comparison, instant, require",
                       "from .data import DEFAULT_WINDOW, factor_cost_comparison, instant, later_factor_cost_comparison, require")
    page = attach_once(page, "\n\ndef render(template, payload", PAGE + "\n\ndef render(template, payload")
    marker = '                + (factor_cost_card(payload["decision_at"]) if window == DEFAULT_WINDOW else "")'
    page = attach_once(page, marker, marker + '\n                + (later_factor_cost_card(payload["decision_at"]) if window == DEFAULT_WINDOW else "")')
    prepared = {"data.py": data, "page.py": page}
    patch = []
    for name, content in prepared.items():
        path = str((DOMAIN / name).relative_to(ROOT))
        compile(content, str(DOMAIN / name), "exec")
        save(HERE / name, content)
        patch.extend(unified_diff(originals[name].splitlines(keepends=True), content.splitlines(keepends=True),
                                  fromfile=f"a/{path}", tofile=f"b/{path}"))
    save(HERE / "PORTAL_WAVE20_LATER.patch", "".join(patch))
    binding = {"files": {key: pin(HERE / key) for key in (*prepared, "PUBLICATION.json", "PORTAL_WAVE20_LATER.patch")},
               "canonical_original": {name: pin(DOMAIN / name) for name in originals}}
    save(HERE / "PATCH_BINDING.json", json.dumps(binding, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"status": "PORTAL_LATER_FACTOR_COST_PRIVATE_PATCH_PREPARED", "recorded_at": release["recorded_at"]},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
