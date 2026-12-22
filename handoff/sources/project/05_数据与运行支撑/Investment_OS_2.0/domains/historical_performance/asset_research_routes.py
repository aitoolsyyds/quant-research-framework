"""Read-only HTTP and HTML views for the opt-in local research preview."""
from decimal import Decimal
from html import escape
import sqlite3
from urllib.parse import urlencode

from domains.user_config.routes import parse_query

from . import asset_research, asset_unit_claim, page, physical_terminal_preview


API = "/api/asset-research-preview"
PAGE = "/apps/web/asset-research-preview"
EVENTS = {"initial_cash": "期初资金", "buy": "样例买入", "sell": "样例卖出", "accrue": "股息应收",
          "pay": "样例股息支付", "open": "样例开仓", "mark": "参考报价估值",
          "expiry": "到期结算应收", "cash_delivery": "样例现金结算", "close": "模型卖出平仓",
          "rebalance": "按冻结开盘价模拟买入", "cash_merger_receivable": "确认现金并购应收",
          "receivable_valuation": "期末保留现金并购应收", "unit_claim_valuation": "条件转换权利估值",
          "carried_prior_close": "沿用账本持仓的前日估值", "settle": "收盘结算截面",
          "deliver_shares": "双腿交割完成", "do_not_exercise": "确认不行权"}
LABEL = "本机资产历史研究预览"
CASES = {"spy-etf": "SPY ETF", "spx-cash": "SPX 2023-09-15 看涨 4490",
         asset_research.ETF_CLOSE_CASE: "SPY ETF · 两个收盘截面",
         asset_research.OCTOBER_CASE: "SPX 2023-10-20 看跌 4490",
         asset_research.SPY_SAME_DAY_CASE: "SPY 2023-09-15 看涨 440 · 同日双报价",
         asset_unit_claim.CASE: asset_unit_claim.LABEL,
         **physical_terminal_preview.CASES}


def spy_same_day_card(data):
    sample = data["spy_same_day"]
    open_quote, close_quote = sample["quotes"]
    rows = []
    for label, quote, action, amount in (
        ("15:45 ET", open_quote, "按卖一买入，支出", sample["opening_debit_usd"]),
        ("EOD", close_quote, "按买一卖出，收回", sample["closing_credit_usd"]),
    ):
        observed = quote["market_observation_utc"]
        rows.append((label, escape(quote["bid_usd_per_point"]), escape(quote["ask_usd_per_point"]),
                     page.time_text(observed) if observed is not None else "实际报价事件时刻未知",
                     escape(f"{action} {amount} USD")))
    details = (
        f'<p class="history-body">{escape(sample["quote_date"])} · {escape(sample["quote_source"])}。'
        f'期初模拟资金 {escape(sample["starting_cash_usd"])} USD，{sample["contracts"]} 张，'
        f'每报价点 {sample["premium_multiplier_usd"]} USD。研究模型假定零佣金。'
        '该样例仅供隔离研究预览。</p>'
        + page.table(("盘口档位", "买一（USD/点）", "卖一（USD/点）", "报价记录时点", "模型现金变动"), rows)
        + f'<p class="history-body">模型关账采用纽约时间 16:15（{page.time_text(sample["modeling_cutoff_at"])}）。'
        f'03 本机记录于 {page.time_text(sample["local_03_recorded_at"])}。'
        '项目当年收件时间、实际券商成交与现金清算时间未知。</p>'
    )
    legacy = sample["separate_physical_expiry"]
    details += ('<details class="history-body"><summary>独立的 SPY 实物到期研究记录</summary>'
                f'<p>旧样例仍有 {legacy["unresolved_contracts"]} 张实物交割待查。'
                f'旧样例账本 <code>{escape(legacy["source_ledger_id"])}</code></p></details>')
    return page.card("双报价与同日模拟", details, "asset-spy-same-day")


def usd_amount(value):
    return f'<span title="{escape(value)}">{Decimal(value):.8f}</span>'


def merger_card(merger):
    entries = (
        ("法律生效日", escape(merger["legal_effective_date"])),
        ("完成证据最迟可用参考", page.time_text(merger["completion_evidence_available_by"])),
        ("模拟注销股数", escape(merger["retired_units"])),
        ("合约对价（USD/股）", escape(merger["contract_usd_per_share"])),
        ("按合约计算的应收（USD）", usd_amount(merger["receivable_usd"])),
        ("期末隔离现金余额（USD）", usd_amount(merger["isolated_cash_usd"])),
        ("当时实际券商到账", "未知"),
        ("全股票池正式基准", "缺合格基准"),
    )
    return page.card(
        f'{escape(merger["ticker"])} 现金并购应收',
        '<dl class="history-details">' + "".join(f"<div><dt>{label}</dt><dd>{value}</dd></div>"
                                                 for label, value in entries) + "</dl>"
        '<p class="history-body">隔离研究席位按原冻结股数计算应收，应收留在估值里。'
        '项目当年实收时间未知。现金金额显示至 8 位小数，数据接口保留原精度。</p>',
        "asset-cash-merger",
    )


def case_navigation(cases, label, case, decision_at):
    links = []
    for key, text in cases.items():
        params = {"case": key}
        if decision_at:
            params["decision_at"] = decision_at
        href = escape(PAGE + "?" + urlencode(params))
        current = ' aria-current="page" class="history-current"' if case == key else ""
        links.append(f'<a href="{href}"{current}>{escape(text)}</a>')
    return f'<nav class="history-strategies" aria-label="{label}">' + "".join(links) + "</nav>"


def render(template, result=None, *, case=None, decision_at=None):
    contents = (f'<section class="page-heading"><div><h1>{LABEL}</h1></div>'
                f'<a class="button" href="{page.PAGE}">返回历史研究绩效</a></section>'
                + case_navigation(CASES, "资产与合约", case, decision_at)
                + case_navigation(asset_research.MERGER_CASES, "现金并购案例", case, decision_at))
    if result is not None and result["status"] != "available":
        contents += '<p class="history-body">该时点尚无可用预览。</p>'
    elif result is not None:
        data = result["data"]
        merger = data.get("cash_merger")
        unit_claim = data.get("unit_claim")
        physical = data.get("physical_terminal")
        report = dict(data["report"])
        report["benchmarks"] = [dict(row, kind=kind) for kind, row in report["benchmarks"].items()]
        dates = ('<dl class="history-details">'
                 f'<div><dt>资产</dt><dd>{escape(data["evidence"]["instrument_id"])}</dd></div>'
                 f'<div><dt>历史估值截止</dt><dd>{page.time_text(report["valuation_as_of"])}</dd></div>'
                 f'<div><dt>隔离报告输入齐备</dt><dd>{page.time_text(report["first_input_complete_at"])}</dd></div>'
                 f'<div><dt>本机首次可用</dt><dd>{page.time_text(result["available_at"])}</dd></div></dl>')
        explanation = ('<p class="history-body">历史报价与条款用于模拟。原市场接收时间和券商资金入账时点缺乏凭证。'
                       '本样例模拟费用为零，期权价差体现于估值。</p>')
        timing = data.get("option_timing")
        if case == asset_research.ETF_CLOSE_CASE:
            explanation = ('<p class="history-body">前一交易日沿用已验证的原账本持仓和分红应收。'
                           '下一交易日读取清仓前的结算截面。隔离模型的费用已经入账。'
                           '2021 年当时的项目行情收件与实际券商付款仍缺凭证。</p>')
        elif physical:
            outcome = "双腿交割完成" if physical["shares"] else "确认不行权"
            explanation = ('<dl class="history-details" id="physical-terminal">'
                           f'<div><dt>处置</dt><dd>{outcome}</dd></div>'
                           f'<div><dt>交割股数</dt><dd>{physical["shares"]}</dd></div>'
                           f'<div><dt>行权现金变动</dt><dd>{escape(physical["cash_delta"])} USD</dd></div></dl>'
                           '<p class="history-body">隔离测试账户。券商成交和正式准入均无记录。</p>')
        elif merger or unit_claim or "spy_same_day" in data:
            explanation = ""
        elif timing:
            def observed_time(key):
                return page.time_text(timing[key]) if timing[key] is not None else "缺凭证"

            entries = (
                ("报价观察", page.time_text(timing["quote_observed_at"])),
                ("交易所到期日与 SET", escape(timing["exchange_expiry_business_date"] + " · " + timing["exchange_set_value"])),
                ("模拟到期应收检查点", page.time_text(timing["modeled_expiry_at"])),
                ("模拟现金价值检查点", page.time_text(timing["modeled_cash_value_at"])),
                ("03 末笔本机写入", page.time_text(timing["local_03_last_recorded_at"])),
                ("历史报价首次可用", observed_time("quote_historical_first_available_at")),
                ("交易所 SET 首次发布", observed_time("exchange_set_historical_published_at")),
                ("历史项目收件", observed_time("historical_project_intake_at")),
                ("实际券商资金入账", observed_time("broker_cash_posted_at")),
            )
            dates += '<dl class="history-details">' + "".join(
                f'<div><dt>{label}</dt><dd>{value}</dd></div>' for label, value in entries) + "</dl>"
            evidence = data["evidence"]
            seals = (("03 SQLite", evidence["sqlite"]["sha256"]), ("04 报告", evidence["report"]["sha256"]))
            explanation += '<details><summary>封存来源 SHA-256</summary>' + "".join(
                f'<p>{label} <code>{escape(value)}</code></p>' for label, value in seals) + "</details>"
        contents += page.card("数据与时点", dates + explanation, "asset-research-dates")
        if "spy_same_day" in data:
            contents += spy_same_day_card(data)
        if merger:
            contents += merger_card(merger)
        if unit_claim:
            contents += asset_unit_claim.render_card(unit_claim)
        contents += page.report_cards({"report": report, "strategy_split": []})
        cash = usd_amount if merger else escape
        rows = [(escape(row["business_date"]), EVENTS[row["kind"]], cash(row["available_cash"]),
                 cash(row["receivable_exact"]), escape(str(row["position_quantity"])), str(row["unit_multiplier"]),
                 escape(row["cumulative_fees"])) for row in data["checkpoints"]]
        contents += page.card("模拟账本截面", page.table(
            ("账本业务日", "事件", "可用现金 USD", "应收 USD", "份数或张数", "单位乘数", "累计费用 USD"),
            rows), "asset-research-checkpoints")
    shell = page.shell(template, title=LABEL, footer="隔离历史研究")
    return page.replace_once(shell, '<main id="content"></main>',
                             '<main id="content" class="history-dashboard">' + contents + '</main>')


def get(handler, url, state_dir, template):
    if handler.headers.get_all("Host") != [f"127.0.0.1:{handler.server.server_port}"]:
        return handler.send_json(400, {"error": "INVALID_HOST"})
    query = {}
    try:
        query = parse_query(url.query, {"case", "decision_at"})
        if not query.get("case"):
            if url.path == PAGE and not query:
                return handler.send_body(200, "text/html; charset=utf-8", render(template).encode())
            return handler.send_json(400, {"error": "ASSET_RESEARCH_CASE_REQUIRED"})
        archive = asset_research.AssetResearchPreview(asset_research.preview_path(state_dir))
        result = archive.view(query["case"], query.get("decision_at"))
    except ValueError as error:
        if str(error) == asset_research.MISSING:
            return handler.send_json(404, {"error": str(error)})
        integrity_case = query.get("case") in (
            asset_research.CASE_CATALOGS.keys() | asset_research.MERGER_CASES.keys()
            | physical_terminal_preview.CASES.keys()
            | {asset_research.ETF_CLOSE_CASE, asset_unit_claim.CASE}
        )
        status = 409 if integrity_case and str(error).startswith(
            ("ASSET_RESEARCH_", "HISTORY_HASH_", "HISTORICAL_", "OPTION_", "ACCEPTED_RESEARCH_",
             "SPY_CLOSE_", "CASH_MERGER_", "ETF_CLOSE_", "UNIT_CLAIM_", "PHYSICAL_TERMINAL_")) else 400
        return handler.send_json(status, {"error": str(error)})
    except (OSError, KeyError, sqlite3.Error):
        return handler.send_json(409, {"error": "ASSET_RESEARCH_PREVIEW_INVALID"})
    if url.path == PAGE:
        body = render(template, result, case=query["case"], decision_at=query.get("decision_at"))
        return handler.send_body(200, "text/html; charset=utf-8", body.encode())
    return handler.send_json(200, result)
