"""Import the two reviewed Citigroup historical value versions as one transaction."""
from contextlib import closing
import json

from . import store


KEY = "citi-value"
WAVE10 = store.RESEARCH / "wave10"
RECEIPT_SHA = "e07297f7997a6f886f5f5be28787491779b151048096d0d9c7fe43531e2c87fb"
INITIAL, REFRESH = ("initial", "refresh")
TITLES = {
    "CITI_Q2_MARK": "花旗二季报日历史收盘",
    "CITI_Q3_MARK": "花旗三季报日历史收盘",
    "JPM_EARNINGS": "摩根大通第三季度财务",
    "JPM_Q3_MARK": "摩根大通同日历史收盘",
    "CITI_NEXT_SESSION_REVIEW": "花旗次日事后开盘参考",
    "CITI_PRE_RENEWAL_MARK": "花旗四季报前一交易日历史收盘",
}
EXECUTION_FIELDS = ("buy_price_cap", "executable_quote_usd", "order_target")


def verified_replay():
    receipt = store.read(WAVE10 / "RESULT.json", RECEIPT_SHA)
    path = WAVE10 / "replay.json"
    relative = str(path.relative_to(store.PROJECT))
    source_hash, = [item["sha256"] for item in receipt["deliverables"] if item["path"] == relative]
    replay = store.read(path, source_hash)
    store.require(replay["status"] == "PASS_VALUE_REPLAY_EXECUTION_UNVERIFIED"
                  and replay["case"] == "CITI_NYSE_COMMON_Q3_2024_VALUE_RESEARCH",
                  "CITI_RESEARCH_PACKAGE_MISMATCH")
    capture = store.iso(replay["local_source_capture_at"])
    for stage in (INITIAL, REFRESH):
        card, snapshot = replay["cards"][stage], replay["snapshots"][stage]
        evidence = snapshot["evidence"]
        cutoff = store.iso(card["decision_at"])
        store.require(
            card["card_id"] == store.digest({k: v for k, v in card.items() if k != "card_id"})
            and card["snapshot_sha256"] == snapshot["snapshot_sha256"] == store.digest(
                {k: v for k, v in snapshot.items() if k != "snapshot_sha256"})
            and card["instrument_id"] == replay["security"]["instrument_id"] == "SEC-CIK:0000831001:COMMON"
            and card["symbol"] == "C" and card["exchange_mic"] == "XNYS" and card["path"] == "value"
            and card["eligible_case"] is True and card["execution_eligible"] is False
            and all(card[key] is None for key in EXECUTION_FIELDS)
            and snapshot["usage"] == "historical_research" and snapshot["execution_eligible"] is False
            and store.iso(snapshot["as_of"]) == cutoff < capture
            and store.iso(snapshot["source_capture_at"]) == capture
            and card["evidence_ids"] == {k: row["id"] for k, row in evidence.items()}
            and all(store.iso(row["data"]["available_at"]) <= cutoff
                    and store.iso(row["data"]["ingested_at"]) == capture for row in evidence.values()),
            "CITI_CARD_OR_CLOCK_MISMATCH",
        )
    original, renewal = (replay["cards"][stage] for stage in (INITIAL, REFRESH))
    transition = replay["transition"]
    refresh_at = store.iso(transition["effective_at"])
    store.require(
        transition == dict(action="withdraw", supersedes=original["card_id"], replacement=renewal["card_id"],
                           effective_at=renewal["decision_at"], cause="new_comparable_reporting_period")
        and store.iso(original["decision_at"]) < refresh_at < store.iso(original["valid_until"])
        and original["decision"] == "candidate" and renewal["decision"] == "watch"
        and original["evidence_ids"]["CITI_EARNINGS"] == "c_q3"
        and renewal["evidence_ids"]["CITI_EARNINGS"] == "c_q4"
        and "CITI_NEXT_SESSION_REVIEW" not in original["evidence_ids"]
        and store.iso(replay["snapshots"]["refresh"]["evidence"]["CITI_EARNINGS"]["data"]["available_at"]) == refresh_at
        and original["reported_close_usd"] == replay["valuation"]["citi_current_close_usd"] == "62.64"
        and original["case_buy_price_cap"] == replay["valuation"]["conditional_cap_usd"] == "62.76"
        and renewal["case_buy_price_cap"] is None and renewal["reported_close_usd"] is None,
        "CITI_HISTORICAL_TRANSITION_OR_PRICE_MISMATCH",
    )
    return replay, relative, source_hash


def evidence_rows(snapshot):
    for key, row in snapshot["evidence"].items():
        data = row["data"]
        payload = data["payload"]
        if key == "CITI_EARNINGS":
            title = "花旗第三季度财务" if row["id"] == "c_q3" else "花旗第四季度财务"
        else:
            title = TITLES[key]
        basis = payload.get("clock_basis")
        if basis:
            basis = "按带时刻公开副本保守开放，发行人与 SEC 来源另列于证据数据。"
        elif key == "CITI_NEXT_SESSION_REVIEW":
            basis = "回填日线开盘栏，只供事后核对。"
        else:
            basis = "收盘后 30 分钟的历史估值模型时点，供应商历史接收时刻未知。"
        yield {"id": row["id"], "data": {
            **data, "document_id": title, "source_document_id": data["document_id"],
            "source": {"url": payload.get("issuer_pdf") or payload["source_url"], "clock_basis": basis},
        }}


def portal_records(replay, relative, source_hash):
    initial, refresh = (replay["snapshots"][stage] for stage in (INITIAL, REFRESH))
    close = initial["evidence"]["CITI_Q3_MARK"]["data"]["payload"]["close_usd"]
    figures = initial["evidence"]["CITI_EARNINGS"]["data"]["payload"]
    renewal_figures = refresh["evidence"]["CITI_EARNINGS"]["data"]["payload"]
    ex_post = refresh["evidence"]["CITI_NEXT_SESSION_REVIEW"]["data"]["payload"]["open_usd"]
    valuation = replay["valuation"]
    versions = (
        (INITIAL, initial, [
            f"历史收盘参考 {close} 美元，每股有形账面值 {figures['tangible_book_value_per_share_usd']} 美元，"
            f"比值 {valuation['citi_current_price_to_tbv']} 倍。花旗前季 {valuation['citi_prior_price_to_tbv']} 倍，"
            f"摩根大通同日同季 {valuation['jpm_same_close_price_to_tbv']} 倍。",
            f"零增长和 10% 股权成本下的研究上限为 {valuation['conditional_cap_usd']} 美元。"
            "满足时点、交易资格及数量要求的卖价或竞价价才可用于检查买入条件。"
        ], [
            f"季度年化有形普通股回报率降至 {figures['rotce_pct']}%，低于前季 7.2%。",
            "信用成本同比上升约 45%，从 18.40 亿美元升至 26.75 亿美元。",
            "两家银行的盈利能力和业务组合不同，同业倍数只用作比较。",
        ]),
        (REFRESH, refresh, [
            "2024 年第四季财报进入历史证据时点，撤回原候选并转为观察。",
            f"2024-10-16 的 {ex_post} 美元开盘栏只供事后核对，缺原始竞价消息及可执行双边报价。",
        ], [
            f"每股有形账面值降至 {renewal_figures['tangible_book_value_per_share_usd']} 美元。",
            f"季度年化有形普通股回报率降至 {renewal_figures['rotce_pct']}%。",
        ]),
    )
    records = []
    for stage, snapshot, support, warnings in versions:
        raw = replay["cards"][stage]
        card = {k: v for k, v in raw.items() if k not in ("eligible_case", "card_id")}
        card.update(
            research_case_eligible=raw["eligible_case"],
            trading_eligibility=None,
            can_create_execution_target=False,
            price_purpose="historical_valuation_reference_only",
            supporting_evidence=support,
            counter_evidence=warnings,
            reason_codes=["NO_POINT_IN_TIME_EXECUTABLE_QUOTE"],
            invalidation_rule="新一季同口径财报、重大更正或研究期限届满时，撤回原候选并重评。",
        )
        card["card_id"] = store.digest(card)
        change = None
        if stage == REFRESH:
            change = {**replay["transition"], "supersedes": records[0]["card"]["card_id"],
                      "replacement": card["card_id"]}
        records.append(dict(
            scope="historical", key=KEY, title="花旗集团", symbol="C", card=card, change=change,
            evidence=list(evidence_rows(snapshot)), evidence_mode=snapshot["usage"],
            source_capture_at=snapshot["source_capture_at"], source_capture_kind="actual_public_research_intake",
            source_artifact=relative, snapshot_artifact=relative, source_sha256=source_hash,
            source_card_id=raw["card_id"], source_change=replay["transition"] if change else None,
            security=replay["security"],
        ))
    return records


def append(path):
    replay, relative, source_hash = verified_replay()
    records = portal_records(replay, relative, source_hash)
    with closing(store.connect(path, "rw")) as db, db:
        db.execute("BEGIN IMMEDIATE")
        existing = [store.verified_row(row) for row in db.execute(
            "SELECT * FROM opportunity_version WHERE scope=? AND key=? ORDER BY decision_time",
            ("historical", KEY),
        )]
        adopted = [item for item in existing if item.get("source_sha256") == source_hash]
        if adopted:
            imported = adopted[0]["portal_imported_at"]
            store.require(store.iso(imported) > store.iso(replay["local_source_capture_at"])
                          and adopted == [{**item, "portal_imported_at": imported} for item in records],
                          "CITI_EXISTING_PAIR_MISMATCH")
            return {"inserted": 0, "portal_imported_at": imported}
        store.require(not existing, "CITI_OPPORTUNITY_KEY_ALREADY_IN_USE")
        imported = store.now()
        store.require(imported > store.iso(replay["local_source_capture_at"]), "CITI_IMPORT_PRECEDES_SOURCE")
        for item in records:
            card = item["card"]
            db.execute("INSERT INTO opportunity_version VALUES(?,?,?,?,?,?,?)", (
                card["card_id"], item["scope"], item["key"], store.iso(card["decision_at"]), imported,
                store.digest(item), json.dumps(item, ensure_ascii=False, sort_keys=True),
            ))
    return {"inserted": len(records), "portal_imported_at": imported}
