"""Render the historical research route inside the existing Investment OS shell."""
from decimal import Decimal
from html import escape
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

from . import close_observation
from .data import DEFAULT_WINDOW, factor_cost_comparison, instant, later_factor_cost_comparison, require, window44_coverage


PAGE = "/apps/web/research-history"
BASE = "/apps/web/"
MELBOURNE = ZoneInfo("Australia/Melbourne")
NAV = (
    ('overview', '总览', 'S00'),
    ('personal', '投资配置', 'S01'),
    ('opportunities', '投资机会', 'S02'),
    ('research', '个股研究', 'S02'),
    ('macro', '宏观与行业', 'S02'),
    ('factors', '因子中心', 'S03'),
    ('quant', '策略实验', 'S03'),
    ('portfolio', '选股与组合', 'S04'),
    ('risk', '风险中心', 'S05'),
    ('execution', '模拟交易', 'S06'),
    ('holdings', '资金与持仓', 'S06'),
    ('performance', '绩效复盘', 'S07'),
    ('evolution', '策略改进', 'S08'),
    ('data', '数据中心', 'S09'),
    ('infrastructure', '系统与任务', 'S09'),
)



def replace_once(text, key, replacement):
    require(text.count(key) == 1, "PORTAL_TEMPLATE_CHANGED")
    return text.replace(key, replacement)


def shell(base, *, section="performance", title="历史研究绩效", badge="历史研究",
          footer="历史研究模拟账本", stylesheet="research-history.css"):
    nav = []
    crumb = next(label for key, label, _ in NAV if key == section)
    for key, label, code in NAV:
        active = ' class="active" aria-current="page"' if key == section else ""
        nav.append(f'<a href="{BASE}#{key}" aria-label="{label}"{active}><span>{label}</span><em>{code}</em></a>')
    replacements = (
        ("<title>Investment OS · 投资工作台</title>", f"<title>{escape(title)} · Investment OS</title>"),
        ('href="styles.css"', f'href="{BASE}styles.css"'),
        ("</head>", f'<link rel="stylesheet" href="{BASE}{escape(stylesheet)}"></head>'),
        ('class="brand" href="#overview"', f'class="brand" href="{BASE}#overview"'),
        ('<nav id="navigation" aria-label="主要导航"></nav>', '<nav class="history-sidebar" aria-label="主要导航">' + "".join(nav) + "</nav>"),
        ('<b id="crumb">总览</b>', f'<b id="crumb">{crumb}</b>'),
        ('<span class="demo-badge"><i></i> 只读审阅</span><button class="icon-button" id="help" aria-label="工作台帮助">?</button>',
         f'<span class="demo-badge"><i></i> {escape(badge)}</span>'),
        ('仅显示有来源的记录', escape(footer)),
    )
    for key, replacement in replacements:
        base = replace_once(base, key, replacement)
    before_dialog, marker, tail = base.partition("<dialog")
    require(marker and tail.endswith("</body></html>\n"), "PORTAL_SHELL_CHANGED")
    return before_dialog + "</body></html>\n"


def time_text(value):
    local = instant(value).astimezone(MELBOURNE)
    date_text = local.strftime("%Y-%m-%d %H:%M:%S %Z")
    if local.microsecond:
        date_text = local.strftime("%Y-%m-%d %H:%M:%S.%f %Z")
    utc = escape(value)
    return f'<time datetime="{utc}" title="{utc}">{date_text}</time>'


def decimal_percent(value):
    return f"{Decimal(value):+.2f}%"


def card(title, inner, identifier):
    return (f'<section class="card history-card" aria-labelledby="{identifier}">'
            f'<div class="card-head"><h2 id="{identifier}">{title}</h2></div>{inner}</section>')


def table(headers, rows, css_class=""):
    headings = "".join(f'<th scope="col">{escape(header)}</th>' for header in headers)
    data = "".join('<tr>' + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows)
    return f'<div class="table-wrap"><table class="{css_class}"><thead><tr>{headings}</tr></thead><tbody>{data}</tbody></table></div>'


def config_card(payload):
    configuration = payload["config"]
    if configuration is None:
        details = '<p class="history-body">该判断时点尚无运行绑定配置。</p>'
    else:
        items = [
            ("资金", escape(configuration["budget"] + " " + configuration["currency"])),
            ("最多持仓", escape(str(configuration["max_positions"]))),
            ("单笔数量上限", escape(configuration["max_order_qty"])),
            ("资金及风控配置 ID", escape(configuration["config_id"])),
            ("研究账户", escape(configuration["account_id"])),
            ("生效时间", time_text(configuration["effective_at"])),
        ]
        details = '<dl class="history-details">' + "".join(f"<div><dt>{label}</dt><dd>{value}</dd></div>"
                                                           for label, value in items) + "</dl>"
    versions = payload["config_history"]["versions"]
    if versions:
        rows = [
            (escape(row["config_id"]), "生效" if row["status"] == "effective" else "草案",
             escape(row["budget"] + " " + row["currency"]), time_text(row["saved_at"]))
            for row in versions
        ]
        details += '<details class="history-body"><summary>项目配置版本</summary>' + table(
            ("配置", "状态", "研究预算", "保存时间"), rows) + "</details>"
    return card("运行绑定配置", details, "history-config-title")


def report_cards(payload):
    report = payload["report"]
    if report is None:
        return card("净值报告", '<p class="history-body">该判断时点暂无已发布的净值报告。</p>', "history-report-title")
    currency = report["currency"]
    stats = (
        ("期末净值", report["closing_nav"] + " " + currency), ("扣费净收益", decimal_percent(report["net_return_pct"])),
        ("累计费用", report["fees"] + " " + currency), ("最大回撤", decimal_percent(report["max_drawdown_pct"])),
    )
    if position_limit := report.get("position_limit"):
        stats += (("单股净值上限", decimal_percent(position_limit["cap_pct"])),
                  ("检查点最高单股占比", decimal_percent(position_limit["peak_pct"])))
    details = ('<dl class="history-details">' + "".join(
        f'<div><dt>{label}</dt><dd>{escape(value)}</dd></div>' for label, value in stats) + '</dl>')
    details += table(("估值时间", f"净值（{currency}）", "累计费用", "回撤"),
                     [(time_text(row["at"]), escape(row["nav"]), escape(row["cumulative_fees"]),
                       decimal_percent(row["drawdown_pct"])) for row in report["valuations"]])
    baselines = []
    for row in report["benchmarks"]:
        if row["kind"] == "market":
            label = "市场基准"
            if row.get("benchmark_id"):
                label += "（" + escape(row["benchmark_id"]) + "）"
        else:
            label = "同池等权基准"
        value = decimal_percent(row["cumulative_net_return_pct"]) if row["status"] == "comparable" else "缺可比序列"
        baselines.append((label, value))
    details += '<div class="history-body">' + table(("基准", "累计净收益"), baselines) + "</div>"
    details += ('<details class="history-body"><summary>报告与账本引用</summary>'
                f'<p>报告 <code>{escape(report["report_id"])}</code></p>'
                f'<p>原账本 <code>{escape(report["source_ledger_id"])}</code> · 截面 {report["event_upper_seq"]}</p>'
                f'<p>账本校验 <code>{escape(report["ledger_snapshot_sha256"])}</code></p>'
                f'<p>估值口径 <code>{escape(report["valuation_basis"])}</code></p>'
                f'<p>成本口径 <code>{escape(report["cost_policy"])}</code></p></details>')
    result = card("净值报告", details, "history-report-title")
    if payload["strategy_split"]:
        rows = [(escape(item["strategy"]), escape(item["opening_nav"]), escape(item["closing_nav"]),
                 escape(item["fees"]), decimal_percent(item["net_return_pct"])) for item in payload["strategy_split"]]
        subaccounts = table(("策略", "期初净值", "期末净值", "费用", "扣费净收益"), rows)
        result += card("合并账本内的策略拆分", subaccounts, "history-strategy-split")
    return result


def feedback_card(payload):
    result = payload["feedback"]
    if result["status"] != "available":
        html = '<p class="history-body">该判断时点尚无可用反馈。</p>'
    else:
        value = result["feedback"]
        html = ('<dl class="history-details"><div><dt>首次可用时间</dt>'
                f'<dd>{time_text(value["available_at"])}</dd></div><div><dt>历史估值时间</dt>'
                f'<dd>{time_text(value["valuation_as_of"])}</dd></div></dl>'
                '<div class="history-body"><p>反馈来源为历史研究模拟。'
                f'回放净收益 {decimal_percent(value["net_return_pct"])}。</p>'
                f'<p>反馈 <code>{escape(value["feedback_id"])}</code></p></div>')
    return card("反馈可用性", html, "history-feedback-title")


def close_observation_summary(as_of):
    title = f'{close_observation.SESSION_LABEL} · {close_observation.SESSION_DATE}（纽约）'
    try:
        state = close_observation.view(close_observation.SESSION_DATE, as_of)
    except close_observation.ObservationError as exc:
        body = ("该时点尚无已接收的行情回执。" if str(exc) == "CURRENT_CLOSE_RECEIPT_NOT_YET_AVAILABLE"
                else "该时点的现行日终状态不可核验。")
        details = f'<p class="history-body">{body}</p>'
    except (OSError, ValueError, KeyError, TypeError):
        details = '<p class="history-body">现行日终状态暂不可读。</p>'
    else:
        quotes, verified = state["quotes"], state["verified_close"]
        items = [("行情接收", f'本机已接收 {quotes["row_count"]} 条日线，'
                             f'本交易日 {quotes["session_row_count"]} 条'),
                 ("本机接收时间", time_text(quotes["received_at"])), ("供应商首次发布时间", "未知")]
        if verified:
            items.extend((("状态核查时间", time_text(verified["observed_at"])), ("受管运行", "无已批准运行"),
                          ("现行报告", "无可发布报告"), ("本机报表通知", "无可送达的现行报表")))
        else:
            message = "来源登记有变化，状态待复核" if state.get("verification_changed") else "该时点尚无运行状态核查"
            items.append(("受管运行与报告", message))
        items.append(("外部通知", "此 Portal 查询未启用"))
        details = '<dl class="history-details">' + "".join(
            f'<div><dt>{label}</dt><dd>{value}</dd></div>' for label, value in items) + '</dl>'
    return (f'<section id="current-close-observation" aria-labelledby="current-close-observation-title">'
            f'<h3 class="history-body" id="current-close-observation-title">{title}</h3>{details}</section>')


def close_card(strategy, as_of, *, live):
    live_view = "true" if live else "false"
    current_visibility = "" if live else " hidden"
    query = (
        f'<form class="close-query" action="/api/research-close" method="get"'
        f' data-current-session="{close_observation.SESSION_DATE}" data-observation-api="{close_observation.API}"'
        f' data-live-view="{live_view}">'
        f'<input type="hidden" name="strategy" value="{escape(strategy)}">'
        '<div><label for="close-period">汇总周期</label>'
        '<select id="close-period" name="period"><option value="day">日终</option>'
        '<option value="week">周汇总</option></select></div>'
        '<div><label for="close-date">纽约交易日期</label>'
        '<input id="close-date" name="date" type="date" required aria-describedby="close-date-help">'
        '<small id="close-date-help">周汇总填写该周周一的日期。</small></div>'
        '<div><label for="close-reported-at">报表可见时点（ISO 8601，含时区）</label>'
        '<input id="close-reported-at" name="reported_at" type="text" autocomplete="off"'
        ' maxlength="48" placeholder="留空使用当前时点"></div>'
        '<div><label for="close-managed-run">受管运行 ID（可选）</label>'
        '<input id="close-managed-run" name="managed_run" maxlength="64" autocomplete="off"></div>'
        '<div><label for="close-managed-strategy">受管策略 ID（可选）</label>'
        '<input id="close-managed-strategy" name="managed_strategy" autocomplete="off"'
        ' placeholder="留空使用当前历史策略"></div>'
        '<button class="button" type="submit">查询报表</button></form>'
        f'<p class="history-body"><a href="{BASE}research-close-local-inbox">查看本机收件</a></p>'
        '<p class="close-status history-body" id="close-status" role="status" aria-atomic="true"></p>'
        '<div id="close-result"></div>'
        f'<section id="current-managed-close" aria-labelledby="current-managed-close-title"{current_visibility}>'
        '<h3 class="history-body" id="current-managed-close-title">现行日终</h3>'
        '<div class="history-body" id="current-managed-close-state" aria-live="polite"></div></section>'
        + close_observation_summary(as_of) +
        f'<script defer src="{BASE}research-close.js"></script>'
    )
    return card("日终与周汇总", query, "close-reports")


def factor_cost_card(as_of):
    try:
        result = factor_cost_comparison(as_of)
    except (OSError, KeyError, TypeError, ValueError):
        return card("因子扣费对照", '<p class="history-body">研究回执暂不可核对。</p>', "factor-cost-comparison")
    if result is None:
        return ""
    rows = [(f'{row["start"]} 至 {row["end"]}', *map(decimal_percent, row["net"]), decimal_percent(row["market"]))
            for row in result["windows"]]
    inner = ('<div class="history-body"><p>三种策略按历史开盘价模拟，成交金额按 10 基点计费。SPY 使用同期市场基准。'
             '完整同池收益未齐，无法计算同池超额。</p>'
             + table(("纽约交易日窗口", "Mom12m", "AssetGrowth", "50/50 混合", "同期 SPY"), rows)
             + '<p>研究回执时间 ' + time_text(result["recorded_at"]) + '</p></div>')
    return card("因子扣费对照", inner, "factor-cost-comparison")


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
    coverage = window44_coverage_details(as_of, result["same_pool"])
    inner = (f'<div class="history-body"><p>{escape(start)} 至 {escape(end)}，纽约开盘至开盘，单边 10 基点。</p>'
             + table(("评分口径", "模型", "净收益", "费用（USD）"), rows)
             + f'<p>共同评分混合的净收益比 Mom12m 低 {abs(Decimal(result["blend_minus_mom12m_pp"])):.3f} 个百分点。'
             + f'共同评分的 AssetGrowth 仍缺 {escape(result["common_rejection"])} 的退出开盘与企业行动依据。'
               '共同评分只比较同时有两类分数的证券。</p>'
             + f'<p>同期独立市场基准 SPY {decimal_percent(result["market"])}。'
             + f'同池等权收益暂不可用。未决席次按评分月为 {escape(missing)}。</p>'
             + '<p>研究回执时间 ' + time_text(result["recorded_at"]) + '</p>' + coverage + '</div>')
    return card("后续窗口扣费对照", inner, "later-factor-cost-comparison")


def window44_coverage_details(as_of, official):
    try:
        result = window44_coverage(as_of, official)
    except (OSError, KeyError, TypeError, ValueError):
        return '<p>回溯估值补证暂不可核对，正式同池的缺口见上方。</p>'
    if result is None:
        return ""
    rows = [(f'{row["month"][:4]}-{row["month"][4:]}', row["formal"], row["before"], row["after"])
            for row in result["months"]]
    totals = tuple(sum(row[key] for row in result["months"]) for key in ("formal", "before", "after"))
    rows.append(("合计", *totals))
    description = "补证覆盖固定现金并购的经济应收。历史实收和真实账户到账仍待核，正式同池收益仍缺。"
    if result.get("includes_stock_conversion"):
        description = "回溯估值补证覆盖现金并购应收和普通股换股。历史收件与账户交割仍待核，正式同池收益仍缺。"
    return ('<details id="window44-coverage"><summary>同池收益缺口与回溯估值</summary>'
            + '<p>' + description + '</p>'
            + table(("评分月", "正式未决席次", "回溯补证前", "本次补证后"), rows)
            + '<p>补证登记时间 ' + time_text(result["recorded_at"]) + '</p></details>')


def render(template, payload, entries, explicit_cutoff, window, windows, *, asset_preview_href=None):
    selected = payload["strategy"]

    def location(window, strategy):
        params = {"strategy": strategy}
        if window != DEFAULT_WINDOW:
            params["window"] = window
        if explicit_cutoff:
            params["decision_at"] = payload["decision_at"]
        return escape(PAGE + "?" + urlencode(params))

    def link(href, label, active):
        current = ' aria-current="page" class="history-current"' if active else ""
        return f'<a href="{href}"{current}>{escape(label)}</a>'

    window_links = [link(location(key, entry.get("default_strategy", "combined")), entry["label"], key == window)
                    for key, entry in windows.items()]
    links = [link(location(window, key), entry.label, selected == key) for key, entry in entries.items()]
    input_value = escape(payload["decision_at"]) if explicit_cutoff else ""
    asset_link = (f' <a href="{escape(asset_preview_href)}">本机资产历史研究预览</a>'
                  if asset_preview_href else "")
    contents = (f'<section class="page-heading"><div><h1>历史研究绩效</h1>'
                '<p class="subtitle">采用历史开盘价的研究模拟。撮合流动性尚未验证。</p></div>'
                f'<a class="button" href="{BASE}#performance">返回绩效复盘</a></section>'
                f'<p><a href="{BASE}admitted-research-history">已准入模拟账本</a>{asset_link}</p>'
                '<nav class="history-strategies" aria-label="历史窗口">' + "".join(window_links) + '</nav>'
                '<nav class="history-strategies" aria-label="历史策略">' + "".join(links) + '</nav>'
                f'<form class="history-asof" method="get" action="{PAGE}">'
                f'<input name="strategy" type="hidden" value="{escape(selected)}">'
                f'<input name="window" type="hidden" value="{escape(window)}">'
                '<label for="history-asof">判断时点（ISO 8601，含时区）</label>'
                f'<input id="history-asof" name="decision_at" value="{input_value}" placeholder="留空查询当前时间">'
                '<button class="button" type="submit">查询</button></form>'
                f'<p class="history-observed">当前判断时点 {time_text(payload["decision_at"])}</p>'
                + (close_card(selected, payload["decision_at"], live=not explicit_cutoff) if window == DEFAULT_WINDOW else "")
                + (factor_cost_card(payload["decision_at"]) if window == DEFAULT_WINDOW else "")
                + (later_factor_cost_card(payload["decision_at"]) if window == DEFAULT_WINDOW else "")
                + config_card(payload) + report_cards(payload) + feedback_card(payload))
    return replace_once(template, '<main id="content"></main>',
                        '<main id="content" class="history-dashboard">' + contents + '</main>')
