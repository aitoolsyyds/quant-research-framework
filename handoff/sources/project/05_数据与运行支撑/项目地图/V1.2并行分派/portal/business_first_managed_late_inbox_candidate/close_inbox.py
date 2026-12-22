"""Read the existing local receiver and render its verified batch in Portal."""
from contextlib import closing
from datetime import datetime, timezone
from html import escape
from pathlib import Path
import sqlite3
import sys
from urllib.parse import parse_qs, urlencode

from . import close_inbox_period, managed_local_notice, page, worker_status


PAGE = close_inbox_period.PATH
APP = Path(__file__).resolve().parents[2]
NATIVE = APP.parent / "项目地图/V1.2并行分派/execution/wave15"
KINDS = {
    "session_ready": "日终已就绪", "session_late": "日终逾期",
    "weekly_ready": "周汇总已就绪", "weekly_late": "周汇总逾期",
}


def snapshot(path, worker_db):
    # Reuse the receiver's sealed notice and receipt checks without any delivery call.
    if str(NATIVE) not in sys.path:
        sys.path.insert(0, str(NATIVE))
    from local_delivery import checked, current_time, need, stored_batch, valid_receipt, verify_staged

    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
        db.execute("BEGIN")
        batch = stored_batch(db)
        pending_rows = verify_staged(db, batch)
        receipts = {key: (at, body, digest) for key, at, body, digest in
                    db.execute("SELECT event_id, delivered_at, body, digest FROM inbox")}
        need(set(receipts) <= {row[1] for row in pending_rows}, "LOCAL_INBOX_RECEIPT_WITHOUT_NOTICE")
        rows = []
        for _, key, run_id, body, digest in pending_rows:
            notice = checked((body, digest))
            need(notice["configured_channel"] == "portal_local_inbox" and notice["kind"] in KINDS
                 and notice["event_id"] == key and notice["run_id"] == run_id == batch["stream"]["run_id"],
                 "LOCAL_INBOX_SCOPE_MISMATCH")
            received_at = None
            if key in receipts:
                received_at, *sealed = receipts[key]
                receipt = valid_receipt(checked(sealed), key, digest)
                need(receipt["delivered_at"] == received_at
                     and worker_status.clock(received_at) >= worker_status.clock(notice["last_verified_at"]),
                     "LOCAL_INBOX_DELIVERY_TIME_MISMATCH")
            rows.append((notice, received_at))
    public = worker_status.view(worker_db, current_time())
    worker = public["worker"]
    ordinal = batch["ordinal"]
    need(type(ordinal) is int and 1 <= ordinal <= len(public["events"]), "LOCAL_INBOX_WORKER_BATCH_MISSING")
    bound = public["events"][ordinal - 1]
    need(worker["external_delivery"] is False and worker["04_report_id"] == batch["stream"]["04_report_id"]
         and worker["plan_sha256"] == batch["stream"]["plan_sha256"]
         and bound["published_at_utc"] == batch["published_at_utc"]
         and bound["scheduled_market_at"] == batch["market_cutoff_utc"]
         and bound["checkpoint"]["checkpoint_sha256"] == batch["checkpoint_sha256"]
         and bound["checkpoint"]["local_pending"] == len(rows), "LOCAL_INBOX_WORKER_BINDING_MISMATCH")
    return batch, rows, len(receipts), public["events"]


def managed_section(receipts, unavailable):
    if unavailable:
        return page.card("受管运行通知", '<p class="history-body" role="status">受管运行收件暂不可核验。</p>',
                         "managed-inbox-items")
    if not receipts:
        return ""
    items = []
    for receipt in receipts:
        notice = receipt["notice"]
        day = notice["period"] == "day"
        overdue = notice["schema"] == managed_local_notice.LATE_SCHEMA
        kind = KINDS[("session" if day else "weekly") + ("_late" if overdue else "_ready")]
        details = ""
        if overdue:
            details = " · 应就绪 " + page.time_text(notice["deadline_at"])
            details += " · 未齐 " + escape("、".join(notice["missing_sessions"]))
        query = urlencode({"period": notice["period"], "date": notice["date"], "managed_run": notice["source_run_id"],
                           "managed_strategy": notice["strategy"],
                           "reported_at": notice["observed_at"] if overdue else notice["report_available_at"]})
        href = escape(page.PAGE + "#close-reports?" + query)
        items.append((escape(notice["date"]), escape(notice["strategy"]), kind + details,
                      page.time_text(receipt["delivered_at"]), f'<a href="{href}">查看同源报表</a>'))
    return page.card("受管运行通知", page.table(
        ("纽约交易日或周起始日", "策略", "内容", "首次本机送达", "原报表"), items), "managed-inbox-items")


def render(template, data, state, *, managed=(), managed_unavailable=False):
    heading = ('<section class="page-heading"><h1>本机收件</h1>'
               f'<a class="button" href="{page.PAGE}#close-reports">返回历史研究绩效</a></section>')
    if state == "ready":
        batch, rows, delivered, _ = data
        totals = (
            ("本机已送达", str(delivered)), ("本机待送达", str(len(rows) - delivered)),
            ("外部通知", "未启用"), ("历史行情截止", page.time_text(batch["market_cutoff_utc"])),
            ("原 04 报告", '<code>' + escape(batch["stream"]["04_report_id"]) + '</code>'),
        )
        summary = '<dl class="history-details">' + "".join(
            f'<div><dt>{label}</dt><dd>{value}</dd></div>' for label, value in totals) + '</dl>'
        items = []
        for notice, at in rows:
            link = {"event_id": notice["event_id"]}
            if at is not None:
                link["reported_at"] = at
            detail = escape(PAGE + "?" + urlencode(link))
            day = escape(notice["period_key"])
            kind = KINDS[notice["kind"]]
            label = "查看同源周汇总" if notice["period"] == "weekly" else "查看同源日终"
            items.append((day, kind, "已送达" if at else "待送达", page.time_text(at) if at else "—",
                          f'<a href="{detail}" aria-label="{label} {day} · {kind}">{label}</a>'))
        contents = (page.card("当前本机批次", summary, "inbox-status") +
                    page.card("收件记录", page.table(("纽约交易日或周起始日", "内容", "本机状态", "首次本机送达", "原报表"), items),
                              "inbox-items"))
    else:
        message = {"unconfigured": "此服务尚未配置本机收件。",
                   "unavailable": "本机收件暂时不可读。",
                   "invalid": "本机收件与原发布批次的校验未通过。"}[state]
        contents = page.card("收件状态", f'<p class="history-body" role="status">{message}</p>', "inbox-status")
    shell = page.shell(template, title="本机收件", footer="历史研究本机收件")
    return page.replace_once(shell, '<main id="content"></main>',
                             '<main id="content" class="history-dashboard">' + heading + contents
                             + managed_section(managed, managed_unavailable) + '</main>')


def get(handler, url, db, worker_db, template):
    if handler.headers.get_all("Host") != [f"127.0.0.1:{handler.server.server_port}"]:
        return handler.send_json(400, {"error": "INVALID_HOST"})
    try:
        fields = parse_qs(url.query, keep_blank_values=True, strict_parsing=True, max_num_fields=2)
        if fields and (set(fields) not in ({"event_id"}, {"event_id", "reported_at"})
                       or any(len(values) != 1 or not values[0] for values in fields.values())):
            raise ValueError
        event_id = fields.get("event_id", [None])[0]
        reported = worker_status.clock(fields["reported_at"][0]) if "reported_at" in fields else None
    except (ValueError, OverflowError):
        return handler.send_json(400, {"error": "INVALID_INBOX_QUERY"})
    data, status, state = None, 200, "unconfigured"
    if db is not None:
        try:
            data = snapshot(db, worker_db)
            state = "ready"
            if event_id is not None:
                batch, rows, _, events = data
                selected = next(((notice, delivered) for notice, delivered in rows if notice["event_id"] == event_id), None)
                if selected is None:
                    return handler.send_json(404, {"error": "CLOSE_INBOX_NOTICE_UNKNOWN"})
                notice, delivered = selected
                now = worker_status.clock(datetime.now(timezone.utc).isoformat())
                at = reported or delivered or now
                if at > now:
                    return handler.send_json(400, {"error": "INVALID_INBOX_QUERY"})
                view = close_inbox_period.select(worker_db, batch, notice, events, at)
                body = close_inbox_period.render(template, batch, notice, view, at)
                return handler.send_body(200, "text/html", body.encode())
        except (OSError, sqlite3.Error):
            status, state = 503, "unavailable"
        except (TypeError, ValueError, KeyError, IndexError):
            status, state = 409, "invalid"
    managed, unavailable = [], False
    if event_id is None:
        try:
            managed = managed_local_notice.inbox(handler.state_dir)
        except (OSError, ValueError, sqlite3.Error, TypeError, KeyError):
            unavailable = True
    return handler.send_body(status, "text/html",
                             render(template, data, state, managed=managed, managed_unavailable=unavailable).encode())
