"""Read a received day or week from the same sealed worker checkpoint."""
from contextlib import closing
from datetime import date, timedelta
from html import escape
import sqlite3
from zoneinfo import ZoneInfo

from . import close_reports, page, worker_status


NY = ZoneInfo("America/New_York")
STATUS = {"pending": "待查", "overdue": "逾期", "ready": "已就绪", "backfilled": "已就绪（已补齐）"}
DAILY = {"pending_close": "待收盘", "awaiting_receipt": "待查", "receipt_delayed": "逾期", "ready": "已就绪"}
PATH = "/apps/web/research-close-local-inbox"


def select(worker_db, batch, notice, events, at):
    source = worker_db.with_name("close.sqlite3")
    if worker_db.name != "worker.sqlite3" or source.is_symlink() or not source.is_file():
        raise OSError("CLOSE_INBOX_CHECKPOINT_NOT_CONFIGURED")
    head = events[-1]["checkpoint"]
    close_reports.seal(source, head["checkpoint_sha256"])
    period = {"weekly": "week", "session": "day"}[notice["period"]]
    day = date.fromisoformat(notice["period_key"])
    week = (day - timedelta(days=day.weekday())).isoformat()
    page.require(period != "week" or week == day.isoformat(), "CLOSE_INBOX_PERIOD_INVALID")
    visible, matching = [], False
    strategy = latest = None
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
        db.execute("BEGIN")
        count, upper = db.execute("SELECT COUNT(*),MAX(sequence) FROM observations").fetchone()
        page.require(count == upper == head["observations"], "CLOSE_INBOX_OBSERVATION_PREFIX_MISMATCH")
        records = db.execute(
            "SELECT sequence,as_of,body,digest FROM observations WHERE run_id=? AND week=? ORDER BY sequence",
            (batch["stream"]["run_id"], week),
        )
        for seq, observed, body, fingerprint in records:
            publisher = next(event for event in events if seq <= event["checkpoint"]["observations"])
            row = worker_status.checked(body, fingerprint)
            daily = row["sessions"]
            summary, last = row["weekly"], daily[-1]
            identity = (row["strategy"], row["strategy_id"])
            page.require((strategy is None or strategy == identity)
                         and row["scope"] == notice["scope"] == "historical_research_only"
                         and row["run_id"] == notice["run_id"] == batch["stream"]["run_id"]
                         and row["week"] == summary["key"] == week
                         and row["config_id"] == notice["config_id"] and row["policy_id"] == notice["policy_id"]
                         and worker_status.clock(row["market_cutoff_utc"]) == publisher["scheduled_market_at"]
                         and row["as_of"] == row["last_verified_at"] == observed
                         and worker_status.clock(observed) <= publisher["published_at_utc"]
                         and all(point["report_id"] == batch["stream"]["04_report_id"] for point in [summary, *daily]),
                         "CLOSE_INBOX_RESEARCH_BINDING_MISMATCH")
            strategy = identity
            if summary["status"] == "ready":
                page.require(all(point["status"] == "ready" for point in daily)
                             and all(summary[key] == last[key] for key in ("event_upper_seq", "valuation_as_of", "closing_nav"))
                             and last["last_ledger_snapshot_id"], "CLOSE_INBOX_WEEK_SNAPSHOT_MISMATCH")
            point = summary if period == "week" else next((point for point in daily if point["key"] == day.isoformat()), None)
            if observed == notice["evaluated_as_of"] and publisher["ordinal"] <= batch["ordinal"]:
                matching = point == notice["evidence"]
            if publisher["ordinal"] <= batch["ordinal"] and publisher["published_at_utc"] <= at:
                page.require(point is not None, "CLOSE_INBOX_PERIOD_MISMATCH")
                visible.append((seq, publisher["published_at_utc"], fingerprint, row))
                latest = row
    close_reports.seal(source, head["checkpoint_sha256"])
    page.require(matching, "CLOSE_INBOX_NOTICE_CHECKPOINT_MISMATCH")
    period_view = close_reports.period_view(visible, period, day.isoformat())
    return period, strategy, latest, period_view


def summary(label_values):
    return '<dl class="history-details">' + "".join(
        f"<div><dt>{label}</dt><dd>{value}</dd></div>" for label, value in label_values if value is not None) + "</dl>"


def render(template, batch, notice, view, at):
    period, strategy, latest, result = view
    title = "同源周汇总" if period == "week" else "同源日终"
    contents = (f'<section class="page-heading"><h1>{title} · {escape(notice["period_key"])}</h1>'
                f'<a class="button" href="{PATH}">返回本机收件</a></section>'
                '<form class="history-asof" method="get">'
                f'<input type="hidden" name="event_id" value="{escape(notice["event_id"])}">'
                '<label for="inbox-as-of">可见时点（ISO 8601，含时区）</label>'
                f'<input id="inbox-as-of" name="reported_at" value="{escape(at)}" maxlength="48" required>'
                '<button class="button" type="submit">查询同源报告</button></form>')
    if latest is None:
        state = '<p class="history-body" role="status">该时点尚无已发布的同源检查点。</p>'
    else:
        point = latest["weekly"] if period == "week" else next(
            row for row in latest["sessions"] if row["key"] == notice["period_key"])
        close_at = point["last_session_close_at_utc"] if period == "week" else point["session_close_at"]
        state = f'<p class="history-body" role="status">{STATUS[result["phase"]]}</p>'
        values = [("来源策略", escape(strategy[1])), ("可见时点", page.time_text(at)),
                  ("本检查点首次公开", page.time_text(result["period_version"]["reported_at"])),
                  ("纽约收盘", escape(page.instant(close_at).astimezone(NY).strftime("%Y-%m-%d %H:%M %Z"))),
                  ("收盘估值基准时刻", page.time_text(close_at)), ("应收齐报价时点", page.time_text(point["receipt_due_at"])),
                  ("缺收盘报价的交易日", escape("、".join(result["missing_sessions"])) if result["missing_sessions"] else None),
                  ("缺收盘报价的证券", escape("、".join(result["missing_quote_keys"])) if result.get("missing_quote_keys") else None),
                  ("休市", escape("、".join(f'{row["date"]} {row["reason"]}' for row in point.get("holidays", []))) if point.get("holidays") else None),
                  ("原 04 报告 ID", escape(batch["stream"]["04_report_id"])),
                  ("03 运行 ID", escape(notice["run_id"])),
                  ("本周期收盘账本快照 ID", escape(result["ledger_snapshot_id"]) if result["ledger_snapshot_id"] else None),
                  ("本周期账本事件上界", str(result["ledger_event_upper_seq"]) if result["ledger_event_upper_seq"] is not None else None)]
        if result["metrics"] is not None:
            values.extend((label, escape(result["metrics"][key] + unit)) for label, key, unit in (
                ("期初净值", "opening_nav", " USD"), ("期末净值", "closing_nav", " USD"),
                ("扣费净收益", "net_return_pct", "%"), ("费用", "fees", " USD")))
        state += summary(values)
        if period == "week":
            days = [(escape(row["key"]), DAILY[row["status"]],
                     escape(row["closing_nav"] + " USD") if row["status"] == "ready" else "—")
                    for row in latest["sessions"]]
            state += page.table(("纽约交易日", "状态", "收盘净值"), days)
    contents += page.card("本机历史回放", state, "inbox-period")
    shell = page.shell(template, title=title, footer="历史研究本机收件")
    return page.replace_once(shell, '<main id="content"></main>',
                             '<main id="content" class="history-dashboard">' + contents + '</main>')
