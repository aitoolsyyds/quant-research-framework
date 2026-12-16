"""Investment OS forms and readback for local adapter tasks and artifacts."""

from decimal import Decimal
from html import escape
import json
import sqlite3
from urllib.parse import urlencode, urlsplit
from uuid import uuid4

from ..historical_performance.page import replace_once, shell, table
from ..user_config.routes import parse_query, unique_json
from ..user_config.store import EDITABLE, PolicyError, check
from .store import OPERATIONS, outcome_unknown, validate_params
from .registry import TRACKABLE_OPERATIONS
from .cashflow_source import cashflow_issue
from .accept import check_display_receipt


PAGE = "/apps/web/research-tools"
API = "/api/research-tools"
PAGES = {
    "research": ("研究与文档", "research"),
    "quant": ("因子与模型", "quant"),
    "cost": ("历史费用回放", "quant"),
    "performance": ("复盘与对账", "performance"),
    "portfolio": ("组合建议", "portfolio"),
    "risk": ("风险分析", "risk"),
    "execution": ("成交对照", "execution"),
    "experiments": ("实验记录", "evolution"),
    "tools": ("工具配置", "infrastructure"),
    "tasks": ("任务与产物", "infrastructure"),
}
STATUS = {"queued": "排队", "running": "运行中", "succeeded": "已生成产物", "failed": "失败",
          "cancelled": "已取消", "interrupted": "执行中断，需核实结果", "not_started": "尚未执行，等待恢复"}
GROUPS = {"research": {"01"}, "quant": {"02"}, "performance": {"04"}, "tools": {"05"}}
SHADOW_SECTIONS = {"portfolio": "pypfopt.shadow", "risk": "pypfopt.shadow", "execution": "nautilus.shadow"}
SINGLE_OPERATION_SECTIONS = {**SHADOW_SECTIONS, "cost": "vibe.experiment"}


def link(section, **params):
    return PAGE + "?" + urlencode({"section": section, **params})


def form(csrf, action, inner):
    return (f'<form class="tool-form" method="post" action="{PAGE}">'
            f'<input type="hidden" name="csrf" value="{escape(csrf)}">'
            f'<input type="hidden" name="action" value="{action}">{inner}</form>')


def archive_form(csrf, identifier):
    return form(csrf, "submit",
                '<input name="operation" type="hidden" value="mlflow.archive">'
                f'<input name="request_id" type="hidden" value="{uuid4().hex}">'
                f'<input name="source_job_id" type="hidden" value="{escape(identifier)}">'
                '<button class="button">归档到 MLflow</button>')


def shadow_view(operation, section, result):
    label = '<p>隔离模拟样例。结果仅用于分析和对账。</p>'
    if operation == "pypfopt.shadow":
        if section == "risk":
            passed = result["native_03_snapshot_check"]["observed_maximum"]["max_position_pct"]
            denied = result["native_03_limit_denial"]
            rows = [(escape(key), f"{value:.5%}") for key, value in result["volatility_contributions"].items()]
            return (label + f'<p>95% 历史预期损失（日） {result["cvar_95_daily"]:.4%}</p>'
                    + table(("合成标的", "日波动贡献"), rows)
                    + f'<p>03 检查通过。最大单标的占比 {escape(passed)}%。'
                      f'使用 {escape(denied["limit_pct"])}% 上限复验时，03 返回拒绝。'
                      f'<code>{escape(denied["code"])}</code></p>')
        rows = [(escape(key), f"{value:.2%}", str(result["share_proposal"].get(key, 0)))
                for key, value in result["weights_within_investable_budget"].items()]
        return (label + f'<p>样例账户净值 {result["nav_usd"]:,.2f} USD。'
                f'分配后剩余可投资金额 {result["unallocated_from_investable_budget_usd"]:,.2f} USD。</p>'
                + table(("合成标的", "占可投资预算", "建议股数"), rows))
    native = result["native_03_comparison"]
    partial, gap = native["after_fill_duplicate_and_cancel"], native["gap_rejection"]
    rows = [("部分成交并取消剩余", escape(partial["quantity"]), escape(partial["fees"]),
             escape(partial["cash"]), escape(partial["reserved_quantity"])),
            ("开盘跳过限价", escape(gap["quantity"]), escape(gap["fees"]), escape(gap["cash"]),
             escape(gap["reserved_quantity"]))]
    return (label + '<p>NautilusTrader 与 03 使用同一订单、开盘价格和可成交数量。03 回执已核对。</p>'
            + table(("用例", "成交股数", "费用（USD）", "现金（USD）", "剩余占用股数"), rows)
            + f'<p>未知状态查回原订单。最终账本 <code>{escape(partial["ledger_id"])}</code></p>')


def result_view(operation, result, job, filter_text, section):
    if operation in SHADOW_SECTIONS.values():
        return shadow_view(operation, section, result)
    if operation == "dsa.research":
        rows = [(escape(row["source_id"]), escape(row["available_at"])) for row in result["evidence"]]
        return (f'<p>{escape(result["symbol"])} · 历史研究观察 · {escape(result["decision_at"])}</p>'
                + f'<p>项目实际接收时间 {escape(result["actual_project_received_at"])}。仅供事后核对，不能证明当时已收到。</p>'
                + table(("证据", "公开可用时间"), rows)
                + '<h3>支持证据</h3><p>' + escape(" · ".join(result["supporting_evidence"])) + '</p>'
                + '<h3>反证</h3><p>' + escape(" · ".join(result["counter_evidence"])) + '</p>')
    if operation == "dsa.evaluate":
        outcome = result["outcome"]
        return f'<p>固定历史方向 · 日线变动 {outcome["stock_return_pct"]:+.2f}% · 中性判定带内算无明显方向。</p>'
    if operation == "dsa.notice":
        state = "本机预览已生成" if result["status"] == "preview_ready" else "同一场次已生成过预览"
        return f'<p>{state}。{escape(result["content"])}</p>'
    if operation == "knowledge.ingest":
        return f'<p>入库 {result["page_count"]} 个物理页、{result["chunk_count"]} 个文本块。</p>'
    if operation == "knowledge.search":
        rows = []
        for hit in result["hits"]:
            locator = hit["locator"]
            page = str(hit["page"])
            citation = escape(page)
            if urlsplit(locator).scheme == "https" and urlsplit(locator).hostname == "arxiv.org":
                citation = f'<a href="{escape(locator)}" rel="noopener noreferrer">第 {page} 页</a>'
            rows.append((citation, escape(hit["excerpt"])))
        return table(("原 PDF 页码", "原文片段"), rows) if rows else '<p>没有找到对应片段。</p>'
    if operation == "platform.catalog":
        needle = filter_text.casefold()
        rows = []
        for entry in result["rows"]:
            fields = tuple(entry[key] for key in ("definition_id", "component_id", "version", "historical_status"))
            source = entry.get("external_source", {})
            fields += (source.get("evidence_state", "本次未记录"), source.get("candidate", ""), entry["closing_evidence"])
            if needle in " ".join(fields).casefold():
                rows.append(tuple(map(escape, fields)))
        filters = (f'<form class="tool-form" action="{PAGE}"><input type="hidden" name="section" value="tasks">'
                   f'<input type="hidden" name="job" value="{job}"><label>筛选目录 '
                   f'<input type="search" name="filter" value="{escape(filter_text)}" maxlength="100"></label>'
                   f'<button class="button">筛选</button></form>')
        survey = result.get("source_survey")
        evidence_types = ('<p>目录或代码可复用、作者版已发布数值、远程计算候选、项目冻结值已验收，'
                          '分别按各自的证据标记。</p>')
        if survey:
            totals = ' · '.join(f'{escape(label)} {count} 项' for label, count in survey["counts"].items())
            evidence_types += f'<p>{totals}。通过外部来源替换冻结值的定义为 {survey["formal_replacements_accepted"]} 项。</p>'
        return (f'<p>{result["definitions"]} 项定义，{result["components"]} 个输出组件。当前显示 {len(rows)} 项。</p>'
                + evidence_types
                + filters + '<div class="tool-catalog">'
                + table(("冻结定义", "输出组件", "项目版本", "项目历史验收", "来源线索", "候选供应方", "剩余验收"), rows) + '</div>')
    if operation == "platform.compare":
        return (f'<p>WMA30 · {result["finite_pairs"]} 条真实历史数值，超出容差 {result["mismatches"]} 条。'
                '生产替换与性能验证待定。</p>')
    if operation == "platform.quality":
        count = result["distribution"]["count"]
        return f'<p>{escape(result["source_id"])} · 检查了既有批次的 {count} 个分数。</p>'
    if operation == "vibe.valuation":
        return (f'<p>示例假设下每股估值 {result["value_per_share"]:.2f} 美元，'
                f'加权资本成本 {result["wacc"]:.2%}。展开可查财务输入和敏感性。</p>')
    if operation == "vibe.cashflow":
        source = escape(link("research", job=result["source_job_id"]))
        rows = [(str(row["year"]), escape(row["date"]), f'{Decimal(row["projected_cash_usd"]):,.2f}')
                for row in result["projection"]]
        return (f'<p>{escape(result["symbol"])} · 五年现金流情景现值 '
                f'{Decimal(result["present_value_usd"]):,.2f} USD。</p>'
                f'<p>年增长 {escape(result["growth_pct"])}%，年折现 {escape(result["discount_pct"])}%。'
                f'以 {escape(result["valuation_date"])} 为起点，每 365 天折现，范围限五年预测期。</p>'
                f'<p><a href="{source}">回查 SEC 年报及原始现金流输入</a></p>'
                + table(("预测年", "情景日期", "预测现金流（USD）"), rows))
    if operation == "vibe.reconcile":
        return (f'<p>MARA 原账本独立对账通过。期末 {escape(result["native_closing_nav"])} USD，'
                f'累计费用 {escape(result["native_fees"])} USD。</p>')
    if operation == "vibe.experiment":
        scenarios = [(str(row["fee_bps"]), escape(row["fees_usd"]), escape(row["closing_nav"]))
                     for row in result["fixed_path_scenarios"]]
        return (table(("费率（基点）", "模拟费用（USD）", "期末净值（USD）"), scenarios)
                + f'<p>原报告 <code>{escape(result["report_id"])}</code></p>'
                + f'<p>原账本 <code>{escape(result["source_ledger_id"])}</code></p>')
    if operation == "vibe.options":
        return (f'<p>{escape(result["instrument_id"])} · 封存样例的到期损益 '
                f'{escape(str(result["settlement_payoff_usd"]))} USD。到期前情景为模型估计，不能证明实际交割。</p>')
    if operation == "quantstats.replay":
        figures = (("复利净收益", escape(result["compounded_return_pct"]) + "%"),
                   ("最大回撤幅度", escape(result["max_drawdown_magnitude_pct"]) + "%"),
                   ("已公布区间数", str(result["observations"])))
        return ('<p>复算与 04 原报告一致。该结果仅用于历史分析。</p>'
                + table(("指标", "QuantStats 结果"), figures)
                + f'<p>原报告 <code>{escape(result["report_id"])}</code></p>'
                + f'<p>原账本 <code>{escape(result["ledger_id"])}</code></p>')
    if operation == "pandera.snapshot":
        return (f'<p>已验证 {result["rows_validated"]} 条 04 公布估值。校验了字段、金额、'
                'UTC 时序、重复时点和期初基准。</p>'
                + f'<p>原报告 <code>{escape(result["report_id"])}</code></p>')
    if operation == "pandera.policy":
        source = result["policy"]
        href = "/apps/web/user-config?" + urlencode({"strategy": source["strategy_id"]})
        label = "校验通过" if result["validation_status"] == "accepted" else "未通过校验"
        reasons = {"REQUIRED_FIELDS_MISSING": "必填项缺失",
                   "BUDGET_MUST_BE_POSITIVE": "计划资金必须大于零",
                   "SIMULATION_CURRENCY_UNSUPPORTED": "当前模拟消费端仅使用美元",
                   "PERCENTAGE_OUT_OF_RANGE": "百分比超出范围",
                   "POLICY_WITHDRAWN": "原配置已撤回"}
        rows = [(escape(EDITABLE.get(finding["field"], "配置状态")),
                 escape(reasons.get(finding["reason"], finding["reason"]))) for finding in result["findings"]]
        return (f'<p>{label} · 原版本 <code>{escape(source["config_id"])}</code>。此任务不会生效或撤回配置。</p>'
                + (table(("字段", "原因"), rows) if rows else "")
                + f'<p><a href="{escape(href)}">返回资金与风险配置</a></p>')
    if operation == "edgartools.filings":
        names = {"Assets": "总资产", "Liabilities": "总负债", "StockholdersEquity": "股东权益",
                 "CashAndCashEquivalentsAtCarryingValue": "现金及现金等价物"}
        rows = [(escape(row["form"]), escape(row["sec_accepted_at"]), escape(row["period_end"] or "未提供"),
                 f'<a href="{escape(row["url"])}">{escape(row["accession"])}</a>')
                for row in result["events"] + result["statements"]]
        values = [(escape(row["accession"]), escape(row["period_end"]), escape(names[row["concept"]]),
                   f'{row["value"]:,} USD') for row in result["balance_sheet"]]
        note = "资料晚于查询截止收到，不能用于该历史时点的决策。" if result["received_after_cutoff"] else ""
        annual = result.get("annual_cash_flow")
        cash = ""
        if annual:
            filing = annual["filing"]
            labels = {"NetCashProvidedByUsedInOperatingActivities": "经营活动净现金流",
                      "PaymentsToAcquirePropertyPlantAndEquipment": "购建固定资产支出"}
            cash_rows = [(escape(row["period_start"] + " 至 " + row["period_end"]), escape(labels[row["concept"]]),
                          f'{row["value"]:,} USD') for row in annual["facts"]]
            amount = annual["operating_cash_less_ppe_usd"]
            input_text = (f"经营现金流减购建固定资产支出为 {amount:,} USD。"
                          if amount is not None else "缺少同一财年、同一份年报的完整现金流字段，差额暂不计算。")
            cash = (f'<h3>年度现金流</h3><p><a href="{escape(filing["url"])}">{escape(filing["accession"])}</a>'
                    f' · SEC 接收于 {escape(filing["sec_accepted_at"])}。</p>'
                    + (table(("财年期间", "项目", "金额"), cash_rows) if cash_rows else "") + f'<p>{input_text}</p>')
        issuer = escape(result.get("issuer", result["symbol"]))
        return (f'<p>{escape(result["symbol"])} · {issuer} · SEC CIK {escape(result["cik"])} · '
                f'查询截至 {escape(result["as_of"])}。</p>'
                f'<p>本机收件 {escape(result["local_received_at"])}。{note}本结果仅供研究。</p>'
                + (table(("表单", "SEC 接收时间（UTC）", "报告期末", "SEC 原文"), rows)
                   if rows else '<p>在此截止时间内没有找到所选表单。</p>')
                + (table(("申报编号", "报告期末", "项目", "金额"), values)
                   if values else '<p>所选财报无可核对的资产负债表项目。</p>') + cash)
    if operation == "mlflow.archive":
        original = escape(link("tasks", job=result["source_job_id"]))
        labels = {"compounded_return_pct": "复利净收益（%）", "max_drawdown_magnitude_pct": "最大回撤幅度（%）",
                  "observations": "收益区间数", "rows_validated": "校验行数", "native_closing_nav": "原期末净值",
                  "native_fees": "原累计费用", "scenario_count": "成本情景数"}
        lines = [(escape(labels.get(key, key)), escape(str(value))) for key, value in result["metrics"].items()]
        return (f'<p>已从本地 MLflow 读回实验、指标和原产物。记录编号 '
                f'<code>{escape(result["mlflow_run_id"])}</code>。</p>'
                f'<p>原工具版本 <code>{escape(result["source_tool_version"])}</code>。</p>'
                + f'<p><a href="{original}">查看原分析任务及证据</a></p>'
                + table(("指标", "归档值"), lines))
    if operation == "exchange_calendars.preview":
        next_session = result["next_session"]
        next_check = (f'<p>下一交易日 {escape(next_session["session_date"])}，'
                      f'收盘时间 {escape(next_session["earliest_check_at"])}。仅显示预计检查时间。</p>'
                      if next_session else '<p>已发布日历内没有下一收盘时间。</p>')
        return (f'<p>已核对 {result["confirmed_sessions"]} 个交易日，'
                f'当前获准场次 {result["approved_run_count"]} 个。本次仅预览，没有启动日终任务。</p>'
                + next_check + f'<p>来源日历 <code>{escape(result["schedule_sha256"])}</code></p>')
    if operation == "apprise.preview":
        message = result["message"]
        return ("<p>本机预览已生成，未向任何外部渠道发送。</p>"
                f'<h3>{escape(message["title"])}</h3><pre>{escape(message["body"])}</pre>')
    return ""


def render(template, csrf, state, section, detail=None, filter_text="", report_cutoff="", *, jobs_root=None):
    title, nav = PAGES[section]
    page = shell(template, section=nav, title=title, badge="本机研究", footer="项目研究适配与验收",
                 stylesheet="research-tools.css")
    active = detail and detail["status"] in {"queued", "running"}
    if active:
        page = page.replace("</head>", '<meta http-equiv="refresh" content="2"></head>', 1)
    links = "".join(f'<a href="{escape(link(key))}"' + (' aria-current="page"' if key == section else '')
                    + f'>{label}</a>' for key, (label, _) in PAGES.items())
    content = (f'<section class="page-heading"><div><h1>{title}</h1></div></section>'
               f'<nav class="tool-nav" aria-label="研究工具">{links}</nav>')
    content += '<p class="tool-note">历史因子补算和正式策略验收保持暂停。</p>'
    unresolved = detail and outcome_unknown(detail)
    blocked_sources = {
        job["params"]["source_job_id"]
        for job in [*state["jobs"], detail]
        if job and job["operation"] == "mlflow.archive"
        and (job["status"] in {"queued", "running", "not_started"} or outcome_unknown(job))
    }
    return_section = ""
    if section in SINGLE_OPERATION_SECTIONS:
        operation = SINGLE_OPERATION_SECTIONS[section]
        return_section = f'<input name="return_section" type="hidden" value="{section}">'
        descriptions = {
            "portfolio": "用固定的合成输入计算目标权重和整股建议。",
            "risk": "复算波动贡献与尾部风险，并用原 03 规则检查同一份合成建议。",
            "execution": "用已冻结的模拟订单和开盘报价对照 NautilusTrader 与原 03。",
            "cost": "用同一份 MARA 历史成交比较不同费率，保留原报告和对应账本引用。",
        }
        heading = "原账本费用情景" if section == "cost" else "隔离模拟"
        return_link = '<a href="/apps/web/#quant">返回量化实验</a>' if section == "cost" else (
            f'<a href="/apps/web/#{section}">返回{title}工作台</a>')
        content += f'<section class="card tool-card"><h2>{heading}</h2><p>{descriptions[section]}</p>'
        if not detail or detail["status"] == "succeeded":
            content += form(csrf, "submit", return_section
                            + f'<input name="operation" type="hidden" value="{operation}">'
                            + f'<input name="request_id" type="hidden" value="{uuid4().hex}">'
                            + '<button class="button">运行</button>')
        content += f'<p>{return_link}</p>'
        latest = next((job for job in state["jobs"] if job["operation"] == operation), None)
        if not detail and latest:
            content += (f'<p><a href="{escape(link(section, job=latest["id"]))}">查看最近任务</a>'
                        f' · {STATUS[latest["status"]]}</p>')
        content += '</section>'
    if section == "tools":
        close = state.get("close_scheduler")
        if close:
            states = {"no_approved_run": "暂无获准场次", "not_due": "暂无到期场次",
                      "calendar_not_covered": "交易日历待更新", "awaiting_inputs": "等待日终输入",
                      "completed": "日终已核对", "rejected": "日终有拒收", "check_failed": "检查失败"}
            status = states.get(close["status"], "状态未知")
            scope = "隔离回放 · " if close.get("scope") == "isolated_managed_close_control" else ""
            suffix = "。检查记录已过期" if close["stale"] else ""
            content += f'<p>{scope}上次日终检查（UTC） {escape(close["checked_at"])} · {status}{suffix}。</p>'
        rows = []
        for key, settings in state["tools"].items():
            recent = next((job for job in state["jobs"] if job["operation"].split(".")[0] == key), None)
            enabled = settings["enabled"]
            toggle = form(csrf, "settings", f'<input type="hidden" name="tool" value="{key}">'
                          f'<input type="hidden" name="enabled" value="{0 if enabled else 1}">'
                          f'<button class="button">{"停用" if enabled else "启用"}</button>')
            rows.append((escape(settings["repo"]), '<code>' + settings["commit"][:12] + '</code>',
                         escape(settings["license"]), "已找到" if settings["environment_present"] else "缺少环境",
                         STATUS[recent["status"]] if recent else "尚未调用", toggle))
        content += table(("来源", "固定版本", "许可", "环境", "最近任务", "操作"), rows)
    if section in GROUPS:
        actions = []
        for operation, (consumer, label, _) in OPERATIONS.items():
            if detail and detail["status"] != "succeeded" and operation == detail["operation"]:
                continue
            if consumer not in GROUPS[section] or operation in {"pandera.policy", "vibe.cashflow"}:
                continue
            query = ('<label>检索词 <input name="query" maxlength="200" value="Alpha#1"></label>'
                     '<label>可见时点 <input name="as_of" maxlength="50" placeholder="ISO 8601，含时区"></label>'
                     if operation == "knowledge.search" else "")
            if operation == "edgartools.filings":
                from .edgar_source import ISSUERS

                choices = "".join(f'<option value="{symbol}">{symbol}</option>' for symbol in ISSUERS)
                query = (f'<label>发行人 <select name="symbol">{choices}</select></label>'
                         '<label>查询截止 <input name="as_of" maxlength="50" '
                         'placeholder="ISO 8601，含时区，留空取本次收件"></label>')
            if operation == "quantstats.replay" and report_cutoff:
                query = (f'<input type="hidden" name="as_of" value="{escape(report_cutoff)}">'
                         f'<p>报告可见截至 {escape(report_cutoff)}。</p>')
            submit = form(csrf, "submit", f'<input name="operation" type="hidden" value="{operation}">'
                          f'<input name="request_id" type="hidden" value="{uuid4().hex}">{query}'
                          '<button class="button">运行</button>')
            actions.append(f'<section class="card tool-card"><h2>{label}</h2>{submit}</section>')
        content += '<div class="tool-actions">' + "".join(actions) + '</div>'
    if section == "experiments":
        archives = [job for job in state["jobs"] if job["operation"] == "mlflow.archive"]
        sources = [job for job in state["jobs"]
                   if job["operation"] in TRACKABLE_OPERATIONS and job["status"] == "succeeded"
                   and job.get("source_verified") and job["id"] not in blocked_sources]
        content += '<h2>已归档或正在归档</h2>'
        if archives:
            rows = [(f'<a href="{escape(link("experiments", job=job["id"]))}">MLflow 归档</a>',
                     STATUS[job["status"]], escape(job["created_at"])) for job in archives]
            content += table(("记录", "状态", "提交时间（UTC）"), rows)
        else:
            content += '<p>尚无 MLflow 归档记录。</p>'
        content += '<h2>可归档的已核验结果</h2>'
        if sources:
            rows = [(f'<a href="{escape(link("tasks", job=job["id"]))}">{OPERATIONS[job["operation"]][1]}</a>',
                     escape(job["created_at"]), archive_form(csrf, job["id"])) for job in sources]
            content += table(("原任务", "提交时间（UTC）", "操作"), rows)
        else:
            content += '<p>完成绩效复算、估值校验或成本回放后可在这里归档。</p>'
    if detail:
        label = OPERATIONS[detail["operation"]][1]
        control = ""
        if active:
            control = form(csrf, "cancel", f'<input name="job" type="hidden" value="{detail["id"]}">'
                           + return_section + '<button class="button">取消任务</button>')
        elif unresolved:
            control = '<p>请先核对原编号和执行回执，结果未明时不可重试。</p>'
        elif detail["status"] == "not_started":
            control = form(csrf, "resume_queued", f'<input name="job" type="hidden" value="{detail["id"]}">'
                           + return_section + '<button class="button">按原编号恢复</button>')
        elif detail["operation"] == "vibe.cashflow" and detail["error"] in {
                "CASHFLOW_SEC_INPUTS_INCOMPLETE_OR_LATE", "CASHFLOW_SEC_SOURCE_NOT_ACCEPTED",
                "CASHFLOW_SEC_SOURCE_BINDING_INVALID", "INTEGRATION_SOURCE_UNVERIFIED"}:
            control = '<p>原资料不满足计算条件。请在申报资料页选择截止时点前已收到且凭证完整的年报。</p>'
        elif detail["status"] != "succeeded":
            replay = ''.join(f'<input name="{key}" type="hidden" value="{escape(value)}">'
                             for key, value in detail["params"].items())
            control = form(csrf, "submit", f'<input name="operation" type="hidden" value="{detail["operation"]}">'
                           f'<input name="request_id" type="hidden" value="{uuid4().hex}">{replay}'
                           + return_section + '<button class="button">重新运行</button>')
        evidence = ""
        if detail.get("artifact"):
            url = API + "?" + urlencode({"job": detail["id"]})
            result = detail["artifact"]["result"]
            reusable = detail["operation"] in TRACKABLE_OPERATIONS or detail["operation"] == "edgartools.filings"
            try:
                check_display_receipt(detail, jobs_root)
                citation_ok = True
            except (KeyError, TypeError, AttributeError, IndexError, ValueError, ArithmeticError, OSError, RuntimeError):
                citation_ok = False
            if not citation_ok:
                evidence = '<p role="alert">原始资料与引用未能核实。仅可查阅原回执。</p>'
            elif reusable and not detail.get("source_verified"):
                evidence = '<p role="alert">原回执缺少必要凭证或与产物不一致。仅供查阅，不能用于归档或后续计算。</p>'
            else:
                evidence = result_view(detail["operation"], result, detail["id"], filter_text, section)
            if (citation_ok and detail["operation"] == "edgartools.filings" and detail.get("source_verified")
                    and cashflow_issue(result) is None):
                evidence += form(csrf, "submit",
                    '<input name="operation" type="hidden" value="vibe.cashflow">'
                    f'<input name="request_id" type="hidden" value="{uuid4().hex}">'
                    f'<input name="source_job_id" type="hidden" value="{escape(detail["id"])}">'
                    '<label>假设年增长率（%）<input name="growth_pct" type="number" step="0.0001" required></label>'
                    '<label>假设年折现率（%）<input name="discount_pct" type="number" min="0" step="0.0001" required></label>'
                    '<button class="button">计算五年现金流情景</button>')
            evidence += f'<p><a href="{escape(url)}">查看完整产物和接收回执</a></p>'
            if (citation_ok and detail["operation"] in TRACKABLE_OPERATIONS and detail["status"] == "succeeded"
                    and detail.get("source_verified") and detail["id"] not in blocked_sources):
                evidence += archive_form(csrf, detail["id"])
            if citation_ok and detail["operation"] != "platform.catalog":
                evidence += ('<details><summary>展开本次结果</summary><pre>'
                             + escape(json.dumps(result, ensure_ascii=False, indent=2)) + '</pre></details>')
        error = f'<p role="alert">{escape(detail["error"])}</p>' if detail["error"] else ''
        content += (f'<section class="card tool-card"><h2>{label}</h2><p>{STATUS[detail["status"]]}</p>'
                    f'{error}{control}{evidence}</section>')
    if section == "tasks":
        rows = []
        for job in state["jobs"]:
            label = OPERATIONS[job["operation"]][1]
            rows.append((f'<a href="{escape(link("tasks", job=job["id"]))}">{label}</a>',
                         STATUS[job["status"]], escape(job["created_at"]), escape(job["error"] or "")))
        content += (table(("任务", "状态", "提交时间（UTC）", "错误"), rows) if rows else '<p>当前没有任务。</p>')
    return replace_once(page, '<main id="content"></main>', f'<main class="research-tools">{content}</main>')


class ResearchToolsRoutes:
    def __init__(self, *args, research_jobs, **kwargs):
        self.research_jobs = research_jobs
        super().__init__(*args, **kwargs)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path not in (PAGE, API):
            return super().do_GET()
        try:
            self.secure_base()
            fields = parse_query(url.query, {"section", "job", "filter", "as_of"} if url.path == PAGE else {"job"})
            jobs = self.research_jobs
            section = fields.get("section", "research")
            check(section in PAGES, "UNKNOWN_INTEGRATION_SECTION", 404)
            detail = jobs.get(fields["job"]) if "job" in fields else None
            if detail and section in SINGLE_OPERATION_SECTIONS:
                check(detail["operation"] == SINGLE_OPERATION_SECTIONS[section], "INTEGRATION_SECTION_MISMATCH", 409)
            state = {"tools": jobs.settings(), "jobs": jobs.latest()}
            if url.path == API or section == "tools":
                from ..data_support.close_scheduler import latest_status

                state["close_scheduler"] = latest_status(self.state_dir)
            if url.path == API:
                return self.send_json(200, detail if detail is not None else state)
            filter_text = fields.get("filter", "").strip()
            check(len(filter_text) <= 100, "INTEGRATION_FILTER_TOO_LONG", 400)
            report_cutoff = fields.get("as_of", "")
            if "as_of" in fields:
                check(section == "performance", "UNKNOWN_INTEGRATION_INPUT", 400)
                validate_params("quantstats.replay", {"as_of": report_cutoff})
            return self.send_body(200, "text/html", render(self.tiger_index, self.csrf, state, section,
                                                           detail, filter_text, report_cutoff, jobs_root=jobs.root).encode())
        except PolicyError as error:
            return self.error_json(error)
        except (OSError, ValueError, sqlite3.Error):
            return self.send_json(503, {"error": "INTEGRATION_STORE_UNAVAILABLE"})

    def do_POST(self):
        url = urlsplit(self.path)
        if url.path not in (PAGE, API):
            return super().do_POST()
        is_page = url.path == PAGE
        try:
            self.secure_base()
            check(not url.query, "ROUTE_NOT_FOUND", 404)
            raw = self.read_post_body(is_page)
            return_section = None
            if is_page:
                values = parse_query(raw.decode(), {"action", "csrf", "query", "as_of", "operation", "symbol",
                                                    "request_id", "job", "tool", "enabled", "source_job_id",
                                                    "growth_pct", "discount_pct",
                                                    "strategy", "source_config_id", "return_section"})
                self.check_csrf(values.pop("csrf", ""))
                return_section = values.pop("return_section", None)
                if values.get("action") == "submit":
                    params = {}
                    for key in ("query", "as_of", "symbol", "source_job_id", "growth_pct", "discount_pct",
                                "strategy", "source_config_id"):
                        value = values.pop(key, "")
                        if value:
                            params[key] = value
                    values["params"] = params
                if values.get("enabled") in {"0", "1"}:
                    values["enabled"] = values["enabled"] == "1"
            else:
                tokens = self.headers.get_all("X-Portal-CSRF") or []
                self.check_csrf(tokens[0] if len(tokens) == 1 else "")
                values = unique_json(raw)
            action = values.pop("action", None)
            jobs = self.research_jobs
            if return_section is not None:
                expected = SINGLE_OPERATION_SECTIONS.get(return_section)
                submitted = values.get("operation") if action == "submit" else None
                if expected and action in ("cancel", "resume_queued") and "job" in values:
                    submitted = jobs.get(values["job"])["operation"]
                check(expected and submitted == expected, "INTEGRATION_SECTION_MISMATCH", 409)
            if action == "submit":
                check(set(values) == {"operation", "params", "request_id"},
                      "INVALID_INTEGRATION_REQUEST", 400)
                result = jobs.submit(values["operation"], values["params"], values.get("request_id"))
            elif action == "resume_queued":
                check(set(values) == {"job"}, "INVALID_INTEGRATION_REQUEST", 400)
                result = jobs.resume_queued(values["job"])
            elif action == "cancel":
                check(set(values) == {"job"}, "INVALID_INTEGRATION_REQUEST", 400)
                result = jobs.cancel(values["job"])
            else:
                check(action == "settings" and set(values) == {"tool", "enabled"}, "INVALID_INTEGRATION_REQUEST", 400)
                result = jobs.set_enabled(values["tool"], values["enabled"])
            if is_page:
                section = "experiments" if result.get("operation") == "mlflow.archive" else "tasks"
                location = link("tools") if action == "settings" else link(return_section or section, job=result["id"])
                return self.send_body(303, "text/plain", b"", location)
            return self.send_json(202 if action == "submit" else 200, result)
        except PolicyError as error:
            return self.error_json(error)
        except (OSError, ValueError, sqlite3.Error):
            return self.send_json(503, {"error": "INTEGRATION_STORE_UNAVAILABLE"})
