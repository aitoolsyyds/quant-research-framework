"""Small accessible HTML view consuming the same read model as the API."""
from datetime import datetime
from html import escape
from urllib.parse import urlencode, urlsplit
from zoneinfo import ZoneInfo

from ..historical_performance.page import shell as workbench_shell
from .store import REPLAY_SCOPE, STOCK_RESEARCH_SCOPES

TZ = ZoneInfo("Australia/Melbourne")
LABELS = {
    "value": "价值", "short_term": "短期", "candidate": "历史候选", "watch": "观察",
    "insufficient_evidence": "证据不足", "reject": "未达条件", "expired": "已到期",
    "withdraw": "撤回前版", "revise": "修订", "expire": "到期更新",
    "PRICE_WITHIN_CASE_CAP": "样例收盘价低于历史研究价格上限",
    "PRICE_ABOVE_CASE_CAP": "样例收盘价高于历史研究价格上限",
    "REASSESS_VALUATION_AFTER_ACCOUNTING_CORRECTION": "运费会计调查及更正触发原估值重评",
    "NO_VERIFIED_PRE_RELEASE_EPS_CONSENSUS": "缺公告前已冻结、可核实的每股收益市场预期",
    "NO_POINT_IN_TIME_EXECUTABLE_QUOTE": "缺当时可用的可执行报价",
    "NO_FINAL_EPS": "初步公告尚未公布最终每股收益",
    "HISTORICAL_LISTING_NOT_ESTABLISHED": "可见证据无法确认历史上市资格",
    "ANNUAL_BASELINE_OR_PRICE_OR_CALENDAR_MISSING": "年度基准、价格或交易日历证据不足",
    "LATEST_CLOSED_SESSION_PRICE_MISSING": "缺最近已收盘交易日的价格",
    "original_annual_book_value": "原报年度账面权益",
    "reported_regular_close": "公开历史常规收盘价",
    "issuer_final_results": "发行人公布的完整季报业绩",
    "annual_net_income_positive_but_low_relative_to_book": "年度净利润为正，相对账面权益偏低",
    "annual_book_value_is_stale_and_is_not_fair_value": "年度账面权益日期较早，估值用途有限",
    "expense_disclosure_invalidates_original_case": "运费会计调查使原样例估值基准失效",
    "fy_eps_guidance_cut": "发行人下调全年每股收益指引",
    "q3_expense_adjustment": "三季度含运费调整",
    "earnings_delayed_and_accounts_under_investigation": "完整财报延后，运费会计处理处于调查中",
    "price_above_cap": "价格高于演示上限",
    "required_path_evidence_missing": "演示策略所需证据不足",
    "revise_on_new_disclosure_or_expiry": "有新公告或有效期届满时重评",
    "withdraw_if_revision_invalidates_evidence": "证据修订使原判断失效时撤回",
    "FY2023_BASELINE": "2023 财年账面基准", "REGULAR_CLOSE": "公开常规收盘价",
    "Q3_2024_DISCLOSURE": "2024 年第三季度公告", "LISTING": "历史上市资格",
    "public_press_release_end_of_displayed_minute": "已知公告分钟的最晚边界",
    "regular_session_close_plus_30m_model": "收盘后 30 分钟的研究估计",
    "next_et_date_after_sec_filing_date": "SEC 申报日期之后纽约零时的研究估计",
    "original_10k_cover": "10-K 封面，同步沿用申报次日研究边界",
    "equity_usd": "股东权益（美元）", "net_income_usd": "净利润（美元）",
    "close_usd": "常规收盘价（美元）", "session_date": "行情日期",
    "phase": "公告阶段", "preliminary": "初步", "final": "完整",
    "net_sales_usd": "净销售额（美元）", "adjusted_diluted_eps_usd": "调整后摊薄每股收益（美元）",
    "expense_estimate_usd_range": "估计运费区间（美元）",
    "cumulative_expense_correction_usd": "累计运费更正（美元）",
    "forecast_fy_adjusted_diluted_eps_usd": "修订后全年每股收益指引（美元）",
    "prior_fy_adjusted_diluted_eps_guidance_usd": "原全年每股收益指引（美元）",
    "symbol": "标的代码", "exchange_mic": "交易所标识", "period_end": "报告期末",
    "CURRENT_VALUATION_BASELINE_NOT_ESTABLISHED": "缺可用于当期价值判断的估值基础",
    "VERIFIED_PRE_EVENT_EXPECTATION_NOT_ESTABLISHED": "缺经核实的公告前市场预期",
    "CURRENT_BUSINESS_POLICY_APPROVAL_NOT_ESTABLISHED": "缺当期业务政策批准",
    "ACCOUNT_STRATEGY_ANALYSIS_AUTHORIZATION_NOT_ESTABLISHED": "缺账户与策略的分析授权",
    "STRATEGY_BUY_LIMIT_NOT_ESTABLISHED": "缺本策略的当期买入限价",
    "FIRM_UNADJUSTED_ASK_NOT_ESTABLISHED": "缺未复权且可成交的卖一报价",
    "ASK_SIZE_AND_VENUE_NOT_ESTABLISHED": "缺卖一可成交数量及交易场所",
    "EXECUTABLE_QUOTE_EVENT_AVAILABILITY_VALIDITY_NOT_ESTABLISHED": "缺报价事件时间、可用时间及有效性记录",
    "EXECUTABLE_QUOTE_PROJECT_INTAKE_NOT_ESTABLISHED": "缺项目实际接收执行报价的回执",
    "EXECUTABLE_QUOTE_PERMISSION_NOT_ESTABLISHED": "缺执行报价的用途许可",
    "FORMAL_01_DECISION_RECEIPT_NOT_ESTABLISHED": "缺正式 01 决策收件回执",
    "same_security_xnas_ordinary_share": "已核对同一证券的 Nasdaq 普通股上市身份",
    "official_issuer_event_observed": "已取得发行人公开资料",
    "licensed_daily_close_reference": "已读到许可日终估值参考",
    "unverified_business_policy_and_execution_inputs": "正式政策和执行输入仍待验证",
    "RECENT_OFFICIAL_ISSUER_EVENT": "发行人近期公告", "recent_event": "公告内容", "issuer_date": "发行人公告日期",
    "FY2027 Q3 issuer results": "2027 财年第三季度业绩", "quarterly dividend declaration": "季度股息公告",
    "GAAP_EPS_USD": "GAAP 每股收益（美元）", "adjusted_EPS_USD": "调整后每股收益（美元）",
    "dividend_usd": "每股股息（美元）", "asset_class": "证券类型", "common_stock": "普通股",
}
FIELDS = {
    "FY2023_BASELINE": ("period_end", "equity_usd", "net_income_usd"),
    "REGULAR_CLOSE": ("session_date", "close_usd"),
    "Q3_2024_DISCLOSURE": ("phase", "period_end", "net_sales_usd", "adjusted_diluted_eps_usd",
                          "expense_estimate_usd_range", "cumulative_expense_correction_usd",
                          "prior_fy_adjusted_diluted_eps_guidance_usd", "forecast_fy_adjusted_diluted_eps_usd"),
    "LISTING": ("symbol", "exchange_mic"),
    "RECENT_OFFICIAL_ISSUER_EVENT": ("recent_event", "issuer_date", "GAAP_EPS_USD", "adjusted_EPS_USD", "dividend_usd"),
}


def label(value):
    return escape(LABELS.get(value, str(value)))


def clock(value, *, precise=False):
    if value is None:
        return "未取得"
    local = datetime.fromisoformat(value).astimezone(TZ)
    shown = local.strftime("%Y-%m-%d %H:%M:%S.%f %Z" if precise else "%Y-%m-%d %H:%M:%S %Z")
    return f'<time datetime="{escape(value)}" title="{escape(value)}">{shown}</time>'


def nav_url(scope, key=None, as_of=None, known=None):
    query = [("scope", scope)]
    if as_of is not None:
        query.append(("as_of", as_of))
    if known is not None:
        query.append(("known_as_of", known))
    path = "/apps/web/opportunities" + (f"/{key}" if key else "")
    return escape(path + "?" + urlencode(query))


def list_values(values):
    if not values:
        return '<p class="quiet">本版暂无条目。</p>'
    return "<ul>" + "".join(f"<li>{label(value)}</li>" for value in values) + "</ul>"


def definitions(rows):
    return '<dl class="facts">' + "".join(
        f"<div><dt>{title}</dt><dd>{value}</dd></div>" for title, value in rows) + "</dl>"


def shell(index, main, scope, title="机会研究"):
    choice = (("current", "当前 XNAS 研究"), (REPLAY_SCOPE, "研究回放"),
              ("historical", "真实公告案例"), ("synthetic", "合成演示"))
    nav = "".join(f'<a href="{nav_url(key)}" {"aria-current=page" if key == scope else ""}>{label}</a>'
                  for key, label in choice)
    frame = workbench_shell(index, section="research", title=title, badge="机会研究",
                            footer="已登记的历史判断版本", stylesheet="opportunities.css")
    panel = ('<main id="content"><section class="opportunity-workspace">'
             '<a href="/apps/web/#research" class="back">← 返回投资研究</a>'
             '<nav class="opportunity-nav" aria-label="资料范围">' + nav + '</nav>'
             + main + '</section></main>')
    return frame.replace('<main id="content"></main>', panel)


def price_text(item):
    card = item["card"]
    limit = card.get("case_buy_price_cap") if item["scope"] == "historical" else card["buy_price_cap"]
    if limit is None:
        return "本版未设买入条件"
    prefix = "历史样例上限" if item["scope"] == "historical" else "演示上限"
    return f"{prefix} <strong>{escape(limit)} {escape(card['currency'])}</strong>"


def status_text(item):
    css = {"candidate": "good", "watch": "watch", "insufficient_evidence": "missing",
           "reject": "missing", "expired": "missing"}
    state = item["display_status"]
    return f'<span class="badge {css.get(state, "missing")}">{label(state)}</span>'


def window_text(item):
    value = item["card"]["valid_until"]
    return f"有效至 {clock(value)}" if value else "本版无候选有效期"


def cutoff_form(payload, key=None):
    route = "/apps/web/opportunities" + (f"/{key}" if key else "")
    fixture = {"synthetic": "演示证据截止", "historical": "历史证据截止", "current": "当前研究证据截止",
               REPLAY_SCOPE: "研究回放证据截止"}[payload["scope"]]
    return f"""<form method="get" action="{route}" class="time-form" aria-label="按时点查看版本">
<input type="hidden" name="scope" value="{escape(payload['scope'])}">
<label>{fixture}（UTC）<input name="as_of" value="{escape(payload['evidence_as_of'])}" type="text" required spellcheck="false"></label>
<label>Portal 可见截止（UTC）<input name="known_as_of" value="{escape(payload['portal_known_as_of'])}" type="text" required spellcheck="false"></label>
<button type="submit">查看该时点</button></form>"""


def scope_note(scope):
    if scope == "current":
        return "当前 XNAS 普通股的只读研究回放。上市证据限于已核查窗口，日线收盘资料仅供估值。"
    if scope == REPLAY_SCOPE:
        return "独立复核的普通股研究回放。日线收盘仅供估值，无可执行报价、正式判断授权或目标。Portal 以实际登记时间为准。"
    if scope == "historical":
        return "基于真实公告复原的历史判断，只读研究。Portal 可见截止以上线至本地存储的实际导入时间为准。"
    return "以下卡片、证券和资料时点属于 P1 合成演示。"


def listing(index, payload):
    links = []
    for item in payload["items"]:
        card = item["card"]
        target = nav_url(payload["scope"], item["key"], payload["evidence_as_of"], payload["portal_known_as_of"])
        latest = "原候选已撤回" if item["last_withdrawal"] else ""
        oversight = (f'<p class="quiet">Portal 首次可见 {clock(item["portal_imported_at"], precise=True)}</p>'
                     if payload["scope"] in STOCK_RESEARCH_SCOPES else "")
        links.append(f"""<li class="tile"><div class="tile-title"><div>
<p class="tag">{label(card['path'])} · {escape(item['symbol'])}</p>
<h2><a href="{target}">{escape(item['title'])} · {label(card['path'])}</a></h2></div>{status_text(item)}</div>
<p>{price_text(item)}</p><p class="quiet">{window_text(item)}</p>
<p class="quiet">本版截止 {clock(card['decision_at'])}</p>{oversight}{f'<p class="withdrawal">{latest}</p>' if latest else ''}</li>""")
    cards = '<ul class="tile-grid">' + "".join(links) + "</ul>" if links else (
        '<p class="empty" role="status">这个截止组合下暂无可见机会卡。</p>')
    content = '<h1>机会研究</h1><p class="intro">' + scope_note(payload["scope"]) + "</p>"
    return shell(index, content + cutoff_form(payload) + cards, payload["scope"])


def field_text(value):
    if value is None:
        return "未公布"
    if isinstance(value, list):
        return " 至 ".join(field_text(item) for item in value)
    if isinstance(value, int):
        return f"{value:,}"
    return label(value)


def detail_evidence(item, row):
    data = row["data"]
    document = data["document_id"]
    origin = data.get("source", {})
    known_name = "合成可用时点" if item["scope"] == "synthetic" else "研究使用时点"
    summary = [(known_name, clock(data.get("available_at"))),
               ("公布时点", clock(data.get("published_at")))]
    if origin.get("clock_basis"):
        summary.append(("时点口径", label(origin["clock_basis"])))
    values = data.get("payload", {})
    summary.extend((label(key), field_text(values[key])) for key in FIELDS.get(document, ()) if key in values)
    if item["scope"] in STOCK_RESEARCH_SCOPES:
        summary.append(("本机证据观察", clock(data.get("ingested_at"), precise=True)))
    link = origin.get("primary_url") or origin.get("url") or origin.get("public_url")
    direct_link = ""
    if link:
        parsed = urlsplit(link)
        if parsed.scheme == "https" and parsed.hostname and not parsed.username:
            direct_link = f'<p><a href="{escape(link)}" rel="noreferrer">查看公开来源</a></p>'
    return (f'<article class="evidence"><h3>{label(document)}</h3>'
            f'<p class="tag">{escape(row["id"])}</p>{definitions(summary)}{direct_link}</article>')


def current_facts(item):
    card = item["card"]
    window = card["listing_case_window"]
    mark = card["close_reference"]
    listing = ("窗口内已核实 Nasdaq（XNAS）普通股身份"
               if item["case_listing_status"] == "within_recorded_window" else "所选日期超出已核实上市身份窗口")
    return definitions([
        ("上市资格", listing),
        ("上市核查窗口（纽约）", f'{escape(window["from"])} 至 {escape(window["through"])}'),
        ("上市证据本机观察", clock(card["listing_observed_at"], precise=True)),
        ("永久证券 ID", escape(card["permanent_security_id"])),
        ("当前研究输入版本", escape(item["current_input_version"])),
        ("05 收盘估值参考", f'{escape(mark["session_date"])}，仅供估值'),
        ("05 实际收件", clock(mark["actual_source_received_at"], precise=True)),
        ("05 原登记", clock(mark["project_05_registered_at"], precise=True)),
        ("可执行报价", "未取得"),
        ("正式授权、目标和订单", "均无登记"),
    ])


def detail(index, payload, item):
    card = item["card"]
    symbol = escape(item["symbol"])
    local_scope = payload["scope"]
    back = nav_url(local_scope, None, payload["evidence_as_of"], payload["portal_known_as_of"])
    lost = item["last_withdrawal"]
    notice = (f'<p class="withdrawal">原候选已于 {clock(lost["effective_at"])} 撤回。</p>' if lost else "")
    route = escape(f"{item['title']} · ") + label(card["path"])
    context = definitions([
        ("价格条件", price_text(item)), ("有效期", window_text(item)),
        ("本版证据截止", clock(card["decision_at"], precise=local_scope in STOCK_RESEARCH_SCOPES)),
        ("Portal 首次可见" if local_scope in STOCK_RESEARCH_SCOPES else "Portal 实际导入",
         clock(item["portal_imported_at"], precise=local_scope in STOCK_RESEARCH_SCOPES)),
        ("规则", label(card.get("policy_id", card.get("test_policy")))),
        ("失效规则", label(card["invalidation_rule"])),
        ("判断卡版本 ID", f'<code>{escape(card["card_id"])}</code>'),
    ])
    if local_scope in STOCK_RESEARCH_SCOPES:
        context += current_facts(item)
    if local_scope == REPLAY_SCOPE:
        mark = card["close_reference"]
        context += definitions([
            ("研究回放复核", clock(item["replay_reviewed_at"], precise=True)),
            ("05 估值批次", f'<code>{escape(mark["batch_id"])}</code>'),
            ("05 估值摘要", f'<code>{escape(mark["mark_sha256"])}</code>'),
        ])
    reasons = card.get("reason_codes", []) or (card["counter_evidence"] if card["decision"] == "insufficient_evidence" else [])
    supporting = card.get("supporting_evidence", [])
    warnings = card.get("counter_evidence", [])
    evidence = "".join(detail_evidence(item, row) for row in item["evidence"])
    history = []
    for stamp in reversed(item["timeline"]):
        link = nav_url(local_scope, item["key"], stamp["decision_at"], payload["portal_known_as_of"])
        transition = " · " + label(stamp["change"]["action"]) if stamp["change"] else ""
        history.append(f'<li><a href="{link}">{clock(stamp["decision_at"])}</a>'
                       f' <span>{label(stamp["decision"])}{transition}</span></li>')
    panel = f"""<a class="back" href="{back}">← 返回机会列表</a>
<div class="title-row"><h1>{route}</h1>{status_text(item)}</div><p class="intro">{symbol} · {scope_note(local_scope)}</p>
{cutoff_form(payload, item["key"])}
<section class="panel"><h2>判断条件</h2>{context}{notice}</section>
<div class="detail-grid"><section class="panel"><h2>理由与证据</h2>{list_values(reasons + supporting)}</section>
<section class="panel"><h2>反证与风险</h2>{list_values(warnings)}</section></div>
<section class="panel"><h2>证据原件</h2>{evidence or '<p class="quiet">这一时点没有可见证据。</p>'}</section>
<section class="panel"><h2>可见版本</h2><ol class="timeline">{''.join(history)}</ol></section>"""
    return shell(index, panel, local_scope, item["title"] + " · 机会研究")
