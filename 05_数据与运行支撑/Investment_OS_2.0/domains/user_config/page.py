"""Native HTML forms integrated with the existing Investment OS shell."""
from html import escape
from urllib.parse import urlencode
from uuid import uuid4

from domains.historical_performance.page import shell, time_text
from .store import ACTIONS, CURRENCIES, EDITABLE, STRATEGIES, document, missing_settings


BASE = "/apps/web/"
PAGE = BASE + "user-config"
STATUSES = {"draft": "草案", "effective": "生效记录", "withdrawn": "撤回记录",
            "missing": "尚无生效版本", "expired": "已失效"}
ERRORS = {
    "STALE_REVISION": "另一页面已写入新版本。请核对当前版本后重新填写或提交。",
    "DRAFT_BINDING_CHANGED": "草案已变化。请核对当前草案后再确认生效。",
    "ACTIVE_BINDING_CHANGED": "生效版本已变化。请重新核对要撤回的版本。",
    "REQUIRED_FIELDS_MISSING": "草案中还有未填写的生效所需字段。",
    "EXPIRY_MUST_BE_FUTURE": "失效时间必须晚于本次生效时间。",
    "EXPLICIT_CONFIRMATION_REQUIRED": "请选择明确的确认动作。",
    "INVALID_TIME": "请输入包含时区的 ISO 8601 时间。",
    "INVALID_NUMBER": "数量或金额格式有误。",
    "PERCENTAGE_OUT_OF_RANGE": "单标的和回撤比例须在 0 到 100 之间。",
    "BUDGET_MUST_BE_POSITIVE": "计划资金须大于零。",
    "PREFERENCE_TOO_LONG": "风险偏好须在 400 字符以内。",
    "OPENING_DRAFT_EFFECTIVE_USD_REQUIRED": "请先确认生效的美元资金与风控配置。",
    "OPENING_DRAFT_POLICY_CHANGED": "资金与风控配置已更新，请重新核对后保存。",
    "OPENING_DRAFT_CHANGED": "另一页面已保存新版本，请重新核对后填写。",
    "OPENING_DRAFT_NEW_WINDOW_REQUIRES_DRAFT": "请先保存首跑资金草案，再另存为新的首跑窗口。",
    "OPENING_DRAFT_STRATEGY_ID_INVALID": "策略标识须用字母、数字或 . _ : -。",
    "OPENING_DRAFT_CASH_INVALID": "模拟投入须大于零，并精确到美分。",
    "OPENING_DRAFT_FEE_INVALID": "费用须为 0 至 100 的整数基点。",
    "OPENING_DRAFT_CASH_EXCEEDS_BUDGET": "模拟投入超过生效配置的计划资金。",
    "FIRST_DECISION_OUTSIDE_NATIVE_WINDOW": "首次决策时间须在下列结算与开盘时间之间。",
    "FIRST_DECISION_DEADLINE_PASSED": "选定的首次决策时间已过，请选择窗口内的未来时间。",
    "FIRST_DECISION_BINDING_UNAVAILABLE": "当前无法安排首次决策，请核对资金草案和交易窗口。",
    "FIRST_DECISION_PORTAL_DRAFT_SUPERSEDED": "资金草案已更新，请重新核对决策时间。",
    "FIRST_DECISION_CALENDAR_SUPERSEDED": "交易日历已更新，请重新核对窗口。",
    "FIRST_DECISION_SCHEDULE_REVISION_CHANGED": "另一页面已保存新的决策时间，请核对后再提交。",
}


def escaping(value):
    return escape("" if value is None else str(value))


def template(index):
    return shell(index, section="personal", title="资金与风险配置", badge="本地模拟配置",
                 footer="模拟资金与风险政策", stylesheet="user-config.css")


def field(key, value):
    label = EDITABLE[key]
    if key == "risk_preference":
        input_html = f'<textarea rows="3" maxlength="400" name="{key}">{escaping(value)}</textarea>'
    elif key == "currency" or key in {"limit_action", "drawdown_action"}:
        options = {code: code for code in CURRENCIES} if key == "currency" else ACTIONS
        choices = ['<option value="">暂不填写</option>']
        for code, description in options.items():
            selected = " selected" if code == value else ""
            choices.append(f'<option value="{code}"{selected}>{description}</option>')
        input_html = f'<select name="{key}">' + "".join(choices) + "</select>"
    else:
        attributes = {
            "expires_at": 'placeholder="可留空；例如 2026-12-31T23:59:59+11:00" maxlength="35"',
            "max_positions": 'inputmode="numeric" maxlength="6"',
        }
        flags = attributes.get(key, 'inputmode="decimal" maxlength="21"')
        input_html = f'<input name="{key}" value="{escaping(value)}" {flags}>'
    return f"<label>{label}{input_html}</label>"


def hidden(**values):
    return "".join(f'<input type="hidden" name="{key}" value="{escaping(value)}">' for key, value in values.items())


def panel(title, body, key):
    return (f'<section class="card config-card" aria-labelledby="{key}">'
            f'<div class="card-head"><h2 id="{key}">{title}</h2></div><div class="config-body">{body}</div></section>')


def settings_table(record):
    entries = []
    for key, label in EDITABLE.items():
        value = record.get(key)
        if key in {"limit_action", "drawdown_action"}:
            value = ACTIONS.get(value)
        shown = time_text(value) if key == "expires_at" and value else escaping(value)
        entries.append(f'<div><dt>{label}</dt><dd>{shown or "未设置"}</dd></div>')
    return '<dl class="config-detail">' + "".join(entries) + "</dl>"


def active_panel(state, common):
    active = state["effective"]
    if active is None:
        text = "最近版本已撤回。" if state["effective_status"] == "withdrawn" else (
            "最近版本已失效。" if state["effective_status"] == "expired" else "尚无生效版本。")
        return panel("当前生效配置", f"<p>{text}</p>", "config-effective")
    currency_text = ("当前模拟消费端可读。" if active["currency"] == "USD"
                     else "该计划币种已保存，当前 USD 模拟消费端无法使用。")
    details = (f'<p><code>{escaping(active["config_id"])}</code> · 生效于 {time_text(active["effective_at"])}</p>'
               f'<p>{currency_text}</p>' + settings_table(active)
               + f'<form method="post" action="{PAGE}">{common}'
               + hidden(active_id=active["config_id"], action="withdraw")
               + '<button class="button" name="confirmed" value="1" type="submit">确认撤回生效配置</button></form>')
    return panel("当前生效配置", details, "config-effective")


def draft_panel(state, common, supplied):
    pending = state["draft"]
    values = supplied if supplied is not None else (pending or state["effective"] or state["latest_draft"] or {})
    editor = (f'<form method="post" action="{PAGE}">{common}{hidden(action="draft")}'
              '<div class="config-fields">' + "".join(field(key, values.get(key)) for key in EDITABLE)
              + '</div><button class="button primary" type="submit">保存草案</button></form>')
    details = "<p>草案可留空。各项资金和风险条件填齐后，可以确认生效。</p>" + editor
    if pending:
        missing = missing_settings(pending)
        pending_fields = ("<p>待填写：" + "、".join(EDITABLE[key] for key in missing) + "。</p>") if missing else ""
        blocked = " disabled" if missing else ""
        details += ('<div class="config-review"><h3>已保存的待生效版本</h3>'
                    f'<p><code>{escaping(pending["config_id"])}</code> · 保存于 {time_text(pending["saved_at"])}</p>'
                    + settings_table(pending) + pending_fields
                    + f'<form method="post" action="{PAGE}">{common}'
                    + hidden(action="activate", draft_id=pending["config_id"], draft_sha256=document(pending)[1])
                    + f'<button class="button primary" name="confirmed" value="1" type="submit"{blocked}>'
                    '确认此草案生效</button></form></div>')
    return panel("编辑草案", details, "config-draft")


def history_panel(state, csrf):
    if not state["versions"]:
        return panel("版本历史", "<p>尚未保存版本。</p>", "config-history")
    records = []
    newest = list(reversed(state["versions"]))
    for row in newest:
        identifier = escaping(row["config_id"])
        target = escaping(row.get("draft_id") or row.get("supersedes") or row.get("previous_revision"))
        status = STATUSES[row["status"]]
        header = f'<summary>{status} · {time_text(row["saved_at"])} · <code>{identifier}</code></summary>'
        details = f"<p>关联版本 <code>{target or '无'}</code></p>"
        if row["status"] != "withdrawn":
            details += settings_table(row)
            details += ('<form method="post" action="/apps/web/research-tools">'
                        + hidden(csrf=csrf, action="submit", operation="pandera.policy",
                                 request_id=uuid4().hex, strategy=state["strategy"],
                                 source_config_id=row["config_id"])
                        + '<button class="button" type="submit">只读校验此版本</button></form>')
        records.append(f"<details>{header}{details}</details>")
    return panel("版本历史", "".join(records), "config-history")


def opening_panel(state, common, draft):
    draft = draft or {}
    active = state["effective"]
    if not active or active["currency"] != "USD":
        return panel("首跑模拟草案", "<p>确认生效的美元配置后可保存模拟投入。</p>", "config-opening")
    saved = ""
    if draft:
        note = "当前草案待运行批准。" if draft["policy_id"] == active["config_id"] else "策略配置已更新，请重新核对并保存草案。"
        saved = f'<p>已保存于 {time_text(draft["saved_at"])}。{note}</p>'
    fields = (
        ("opening_strategy_id", "策略标识", "strategy_id", 'maxlength="80"'),
        ("initial_cash", "模拟投入（USD）", "initial_cash", 'inputmode="decimal" maxlength="17"'),
        ("fee_bps", "费用（基点）", "fee_bps", 'inputmode="numeric" maxlength="3"'),
    )
    inputs = "".join(f'<label>{label}<input name="{name}" value="{escaping(draft.get(key))}" {attrs} required></label>'
                     for name, label, key, attrs in fields)
    reopen = ('<button class="button" type="submit" name="action" value="opening_draft_new_window">'
              '另存为新的首跑窗口</button>') if draft else ""
    editor = (f'<form method="post" action="{PAGE}">{common}'
              + hidden(expected_opening_draft=draft.get("draft_id", ""))
              + f'<div class="config-fields">{inputs}</div>'
              '<button class="button primary" type="submit" name="action" value="opening_draft">保存首跑草案</button>'
              f'{reopen}</form>')
    return panel("首跑模拟草案", saved + editor, "config-opening")


def first_decision_panel(common, arrangement):
    title = "首次决策时间"
    if arrangement["status"] not in ("available", "scheduled_pending_run_approval", "decision_expired"):
        message = {
            "draft_policy_changed": "请按当前生效配置重新保存资金草案。",
            "window_expired": "原窗口已过。可在上方另存新的首跑窗口。",
            "opening_admitted": "该窗口的模拟期初已接收。",
        }.get(arrangement["status"], "暂无法核对首跑窗口。")
        return panel(title, f"<p>{message}</p>", "config-first-decision")
    binding = arrangement["binding"]
    window = binding["window"]
    limits = (f'<p>期初结算 {time_text(window["baseline_close_at"])}。'
              f'首日开盘 {time_text(window["first_open_at"])}。</p>')
    active = arrangement["schedule"]
    if active:
        limits += f'<p>已安排 {time_text(active["first_decision_at"])}，待运行批准。</p>'
    elif arrangement["status"] == "decision_expired":
        limits += "<p>原决策时间已过，可另选窗口内的未来时间。</p>"
    value = escaping(active["first_decision_at"] if active else "")
    fields = hidden(draft_id=binding["portal_draft"]["draft_id"], draft_sha256=binding["portal_draft"]["sha256"],
                    calendar_sha256=binding["calendar_sha256"], expected_schedule_revision=arrangement["schedule_revision"])
    editor = (f'<form method="post" action="{PAGE}">{common}{fields}'
              f'<label>带时区的决策时间 <input name="first_decision_at" value="{value}" maxlength="40" '
              'placeholder="YYYY-MM-DDTHH:MM:SS+11:00" required></label>'
              '<button class="button primary" type="submit" name="action" value="first_decision">保存决策时间</button></form>')
    return panel(title, limits + editor, "config-first-decision")


def render(template_html, state, csrf, *, notice=None, error=None, supplied=None, opening=None,
           first_decision=None, show_opening=False):
    scope = state["strategy"]
    current = "当前作用域为 " + STRATEGIES[scope]
    common = hidden(strategy=scope, expected_revision=state["revision"], csrf=csrf)
    page = ('<section class="page-heading"><div><h1>资金与风险配置</h1>'
            f'<p class="subtitle">{current}。生效版本仅供本地模拟配置读取。</p></div>'
            f'<a class="button" href="{BASE}#personal">返回个人投资</a></section>')
    links = []
    for key, display in STRATEGIES.items():
        label = ' aria-current="page" class="active"' if key == scope else ""
        href = escaping(PAGE + "?" + urlencode({"strategy": key}))
        links.append(f'<a href="{href}"{label}>{display}</a>')
    page += '<nav class="config-scopes" aria-label="策略作用域">' + "".join(links) + "</nav>"
    if notice:
        page += f'<p class="config-message" role="status">{escaping(notice)}</p>'
    if error:
        message = ERRORS.get(error.code, "请求未完成，请检查输入。")
        if error.fields and error.code != "REQUIRED_FIELDS_MISSING":
            message += " 涉及字段：" + "、".join(EDITABLE[key] for key in error.fields)
        page += f'<p class="config-message config-error" role="alert">{escaping(message)}</p>'
    page += active_panel(state, common) + draft_panel(state, common, supplied)
    if show_opening:
        page += opening_panel(state, common, opening)
    if first_decision:
        page += first_decision_panel(common, first_decision)
    page += history_panel(state, csrf)
    return template_html.replace('<main id="content"></main>', f'<main id="content" class="config-page">{page}</main>')
