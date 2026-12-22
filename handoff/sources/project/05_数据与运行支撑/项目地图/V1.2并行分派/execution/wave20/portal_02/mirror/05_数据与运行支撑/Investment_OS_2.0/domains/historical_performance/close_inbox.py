"""Read the existing local receiver and render its verified batch in Portal."""
from contextlib import closing
from html import escape
from pathlib import Path
import sqlite3
import sys

from . import page, worker_status


PAGE = "/apps/web/research-close-local-inbox"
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
            rows.append((notice["period_key"], KINDS[notice["kind"]], received_at))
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
    return batch, rows, len(receipts)


def render(template, data, state):
    heading = ('<section class="page-heading"><h1>本机收件</h1>'
               f'<a class="button" href="{page.PAGE}#close-reports">返回日终与周汇总</a></section>')
    if state == "ready":
        batch, rows, delivered = data
        totals = (
            ("本机已送达", str(delivered)), ("本机待送达", str(len(rows) - delivered)),
            ("外部通知", "未启用"), ("历史行情截止", page.time_text(batch["market_cutoff_utc"])),
            ("原 04 报告", '<code>' + escape(batch["stream"]["04_report_id"]) + '</code>'),
        )
        summary = '<dl class="history-details">' + "".join(
            f'<div><dt>{label}</dt><dd>{value}</dd></div>' for label, value in totals) + '</dl>'
        items = [(escape(day), kind, "已送达" if at else "待送达", page.time_text(at) if at else "—")
                 for day, kind, at in rows]
        contents = (page.card("当前本机批次", summary, "inbox-status") +
                    page.card("收件记录", page.table(("纽约交易日或周起始日", "内容", "本机状态", "首次本机送达"), items),
                              "inbox-items"))
    else:
        message = {"unconfigured": "此服务尚未配置本机收件。",
                   "unavailable": "本机收件暂时不可读。",
                   "invalid": "本机收件与原发布批次的校验未通过。"}[state]
        contents = page.card("收件状态", f'<p class="history-body" role="status">{message}</p>', "inbox-status")
    shell = page.shell(template, title="本机收件", footer="历史研究本机收件")
    return page.replace_once(shell, '<main id="content"></main>',
                             '<main id="content" class="history-dashboard">' + heading + contents + '</main>')


def get(handler, url, db, worker_db, template):
    if handler.headers.get_all("Host") != [f"127.0.0.1:{handler.server.server_port}"]:
        return handler.send_json(400, {"error": "INVALID_HOST"})
    if url.query:
        return handler.send_json(400, {"error": "INVALID_INBOX_QUERY"})
    data, status, state = None, 200, "unconfigured"
    if db is not None:
        try:
            data = snapshot(db, worker_db)
            state = "ready"
        except (OSError, sqlite3.Error):
            status, state = 503, "unavailable"
        except (TypeError, ValueError, KeyError):
            status, state = 409, "invalid"
    return handler.send_body(status, "text/html", render(template, data, state).encode())
