"""Read-only HTTP and HTML views for the opt-in local research preview."""
from html import escape
import sqlite3

from domains.user_config.routes import parse_query

from . import asset_research, page


API = "/api/asset-research-preview"
PAGE = "/apps/web/asset-research-preview"
EVENTS = {"initial_cash": "期初资金", "buy": "样例买入", "sell": "样例卖出", "accrue": "股息应收",
          "pay": "样例股息支付", "open": "样例开仓", "mark": "参考报价估值",
          "expiry": "到期结算应收", "cash_delivery": "样例现金结算"}
LABEL = "本机资产历史研究预览"


def render(template, result):
    contents = f'<section class="page-heading"><h1>{LABEL}</h1></section>'
    if result["status"] != "available":
        contents += '<p class="history-body">该时点尚无可用预览。</p>'
    else:
        data = result["data"]
        report = dict(data["report"])
        report["benchmarks"] = [dict(row, kind=kind) for kind, row in report["benchmarks"].items()]
        dates = ('<dl class="history-details">'
                 f'<div><dt>资产</dt><dd>{escape(data["evidence"]["instrument_id"])}</dd></div>'
                 f'<div><dt>历史估值截止</dt><dd>{page.time_text(report["valuation_as_of"])}</dd></div>'
                 f'<div><dt>隔离报告输入齐备</dt><dd>{page.time_text(report["first_input_complete_at"])}</dd></div>'
                 f'<div><dt>本机首次可用</dt><dd>{page.time_text(result["available_at"])}</dd></div></dl>')
        contents += page.card("数据与时点", dates + (
            '<p class="history-body">历史报价与条款用于模拟。原市场接收时间和券商资金入账时点缺乏凭证。'
            '本样例模拟费用为零，期权价差体现于估值。</p>'), "asset-research-dates")
        contents += page.report_cards({"report": report, "strategy_split": []})
        rows = [(escape(row["business_date"]), EVENTS[row["kind"]], escape(row["available_cash"]),
                 escape(row["receivable_exact"]), str(row["position_quantity"]), str(row["unit_multiplier"]),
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
    try:
        query = parse_query(url.query, {"case", "decision_at"})
        if not query.get("case"):
            return handler.send_json(400, {"error": "ASSET_RESEARCH_CASE_REQUIRED"})
        archive = asset_research.AssetResearchPreview(asset_research.preview_path(state_dir))
        result = archive.view(query["case"], query.get("decision_at"))
    except ValueError as error:
        if str(error) == asset_research.MISSING:
            return handler.send_json(404, {"error": str(error)})
        return handler.send_json(400, {"error": str(error)})
    except (OSError, KeyError, sqlite3.Error):
        return handler.send_json(409, {"error": "ASSET_RESEARCH_PREVIEW_INVALID"})
    if url.path == PAGE:
        return handler.send_body(200, "text/html; charset=utf-8", render(template, result).encode())
    return handler.send_json(200, result)
