"""Small loopback-only operations workbench."""
import html
import json
import secrets
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlsplit

import store
from common import HERE, evidence, now, read

STYLE = """*{box-sizing:border-box}body{background:#f5f5f0;color:#192620;font:15px system-ui;margin:0}
main{max-width:1060px;margin:auto;padding:32px 20px}header{display:flex;align-items:center;justify-content:space-between;gap:14px;flex-wrap:wrap}
h1{font-size:28px}h2{font-size:18px;margin-top:30px}section,details{padding:14px;background:white;border:1px solid #dce1d9;border-radius:7px;margin:8px 0}
table{border-collapse:collapse;width:100%;text-align:left}th,td{padding:9px;border-bottom:1px solid #eee;vertical-align:top}
th{white-space:nowrap}td{overflow-wrap:anywhere}
button{background:#235343;color:white;border:0;border-radius:4px;padding:8px 12px;font:inherit;cursor:pointer}
input{max-width:135px;padding:7px;font:inherit}form.inline{display:inline-block;margin:3px}summary{cursor:pointer}
pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px}a{color:#174d3c}.empty{color:#536358}
.scroll{overflow:auto}.scroll table{min-width:40rem}footer{color:#536358;margin-top:20px}.hold{color:#684006}
.native-pages{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,15rem),1fr));gap:12px}
.native-card{display:flex;flex-direction:column;min-width:0;padding:16px;background:#fff;border:1px solid #dce1d9;border-radius:7px}
.native-card h3{font-size:17px;margin:0}.native-card p{margin:8px 0}.native-card small{color:#536358}
.native-card a{align-self:flex-start;font-weight:600;margin-top:auto;padding:8px 0 2px}
.native-card a:focus-visible{outline:2px solid #235343;outline-offset:4px}.native-help{color:#536358;margin:10px 0 0}"""

NATIVE_SERVICES = (
    ("daily", "Daily Stock Analysis", "自选股分析、研究报告与 Agent 问股"),
    ("quant", "QuantMind", "量化研究、因子、模型与策略"),
    ("vibe", "Vibe-Trading", "策略回测、研究实验室与模拟交易"),
)


def esc(value):
    return html.escape(str(value if value is not None else ""))


def listing(data, fields):
    if not data:
        return '<p class="empty">暂无记录</p>'
    header = "".join(f"<th>{esc(title)}</th>" for _, title in fields)
    rows = "".join("<tr>" + "".join(f"<td>{esc(row.get(key))}</td>" for key, _ in fields) + "</tr>" for row in data)
    return f'<div class="scroll"><table><thead><tr>{header}</tr></thead><tbody>{rows}</tbody></table></div>'


def native_pages(ports):
    cards = []
    for key, title, description in NATIVE_SERVICES:
        port = ports[key]
        url = f"http://127.0.0.1:{port}/"
        status = "入口未响应"
        connection = HTTPConnection("127.0.0.1", port, timeout=0.3)
        try:
            connection.request("GET", "/")
            with connection.getresponse() as response:
                if 200 <= response.status < 400 and "text/html" in response.getheader("Content-Type", ""):
                    status = "网页已响应"
                else:
                    status = f"服务已响应 · HTTP {response.status}"
        except (OSError, HTTPException):
            pass
        finally:
            connection.close()
        cards.append(f'<article class="native-card"><h3>{esc(title)}</h3><p>{esc(description)}</p>'
                     f'<small>{esc(status)}</small><p><small>{esc(url)}</small></p>'
                     f'<a href="{esc(url)}" target="_blank" rel="noopener noreferrer" '
                     f'aria-label="打开 {esc(title)} 原生网页">打开原生网页 ↗</a></article>')
    return ('<h2 id="native-heading">项目入口</h2><nav class="native-pages" aria-labelledby="native-heading">'
            + "".join(cards) + '</nav><p class="native-help">检查状态时刷新本页。'
            'QuantMind 的业务功能还需连接其 API 服务。</p>')


def native_flows(jobs, vibe_port):
    content = ["<h2>联动任务</h2>"]
    flows = [job for job in jobs if job["kind"] == "native-flow"]
    if not flows:
        content.append('<p class="empty">暂无联动任务</p>')
    for job in reversed(flows):
        flow = json.loads(job["outputs"] or "{}")
        inputs = json.loads(job["inputs"])
        mode = "合成回放" if inputs["fixture"] else "授权数据"
        content.append(f'<details><summary>{esc(inputs["symbol"])} · {mode} · {esc(job["stage"])}</summary>'
                       f'<p>联动编号 {esc(job["id"])} · 投研任务 {esc(inputs["native_task_id"])}</p>'
                       f'<p>研究复核 {esc(flow.get("research_state", "待启动"))} · '
                       f'Qlib 评分 {esc(flow.get("score_state", "待启动"))} · '
                       f'模拟执行 {esc(flow.get("execution", "待验证"))}</p>')
        for field, label in (("hypothesis", "研究假设"), ("score_file", "评分文件"), ("handoff", "研究与评分交接"),
                             ("sandbox_order", "本地模拟指令")):
            if flow.get(field):
                content.append(f'<p>{label} {esc(flow[field])}</p>')
        if flow.get("model_versions"):
            content.append(f'<p>Qlib 模型版本 {esc(" · ".join(flow["model_versions"]))}</p>')
        if flow.get("receipt", {}).get("reason"):
            content.append(f'<p>{esc(flow["receipt"]["reason"])}</p>')
        if job["error"]:
            content.append(f'<p class="hold">{esc(job["error"])}</p>')
        central = next((run_id for run_id in flow.get("vibe_runs", []) if run_id.endswith("-combined-05bps")), None)
        if central:
            url = f'http://127.0.0.1:{vibe_port}/runs/{quote(central, safe="")}'
            content.append(f'<p><a href="{esc(url)}" target="_blank" rel="noopener noreferrer">打开 Vibe-Trading 联合回测 ↗</a></p>')
        content.append("</details>")
    return "".join(content)


def serve(root, port, device, mode, *, demo=False):
    token = secrets.token_urlsafe(24)
    ports = read(HERE / "native-pages.json")
    if any(type(ports.get(key)) is not int or not 1 <= ports[key] <= 65535 for key, _, _ in NATIVE_SERVICES):
        raise ValueError("native-pages.json 需要为 daily、quant、vibe 设置有效端口")
    if len({ports[key] for key, _, _ in NATIVE_SERVICES}) != len(NATIVE_SERVICES) or port in ports.values():
        raise ValueError("项目入口需要使用互不相同的端口")

    class Workbench(BaseHTTPRequestHandler):
        def guarded(self):
            return self.headers.get("Host") == f"127.0.0.1:{self.server.server_port}"

        def response(self, status, body, content_type="text/html; charset=utf-8"):
            raw = body.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'")
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if not self.guarded() or urlsplit(self.path).path not in ("/", "/api/status"):
                self.response(404, "未找到")
                return
            view = store.status(root)
            if self.path == "/api/status":
                self.response(200, json.dumps(view, ensure_ascii=False), "application/json; charset=utf-8")
                return

            def form(action, label, job="", reviewer=False):
                if demo:
                    return ""
                person = '<label>复核人 <input name="reviewer" required maxlength="80"></label> ' if reviewer else ""
                return (f'<form class="inline" method="post" action="/{action}">'
                        f'<input type="hidden" name="csrf" value="{token}">'
                        f'<input type="hidden" name="job" value="{esc(job)}">'
                        f'{person}<button type="submit">{label}</button></form>')

            content = ["<!doctype html><html lang='zh-CN'><meta charset='utf-8'>"
                       "<meta name='viewport' content='width=device-width,initial-scale=1'>"
                       f"<title>Investment OS 2.0</title><style>{STYLE}</style><main><header>"
                       f"<h1>Investment OS 2.0</h1><div>{form('research','发起 Alphabet 财报研究')}"
                       f"{form('tick','执行一次 tick')}</div></header>",
                       ('<p class="hold">本机体验 · 合成数据 · 查看投研、回测和模拟账本</p>' if demo else
                        f'<p class="hold">设备 {esc(device)} · {esc(mode)} · 隔离模拟</p>'),
                       native_pages(ports),
                       "" if demo else native_flows(view["jobs"], ports["vibe"]),
                       "<h2>任务</h2><section>" + listing(view["jobs"], [
                           ("business_key", "任务"), ("state", "状态"), ("stage", "检查点"),
                           ("attempts", "尝试"), ("error", "失败或等待原因")]) + "</section>",
                       "<h2>研究卡与待复核事项</h2>"]
            revisions = {s["previous_id"]: s["id"] for s in view["snapshots"] if s["previous_id"]}
            cards = 0
            for job in view["jobs"]:
                outputs = json.loads(job["outputs"] or "{}")
                if job["state"] in ("failed", "waiting"):
                    content.append(form("retry", "重试", job["id"]))
                if "card" not in outputs:
                    continue
                cards += 1
                card = outputs["card"]
                snap = card["snapshot"]
                link = f'<p><a href="{esc(snap["source"])}">SEC 公告原文</a></p>' if snap["source"].startswith("https://www.sec.gov/Archives/edgar/") else ""
                content.append(f'<details><summary>{esc(card["id"])} · {esc(card["status"])}</summary>'
                               f'<p>GAAP {esc(card["gaap_change_pp"])} 个百分点，调整后 {esc(card["adjusted_change_pp"])} 个百分点</p>{link}'
                               f'<p>上一版 {esc(snap["previous_snapshot_id"])}　修订版 {esc(revisions.get(snap["id"]))}</p>'
                               f'<p>{esc(card["scope_limit"])}</p>'
                               f'<pre>{esc(json.dumps(card, ensure_ascii=False, indent=2))}</pre>'
                               + (form("approve", "记录复核", job["id"], reviewer=True) if job["state"] == "review" else "")
                               + "</details>")
            if not cards:
                content.append('<p class="empty">暂无研究卡</p>')
            content.append("<h2>验证结果</h2>")
            reports = sorted(root.glob("runs/*/backtests/validation.json"), reverse=True)
            if not reports:
                content.append('<p class="empty">暂无回测记录</p>')
            for report in reports:
                value = read(report)
                lines = [{**run, **run["stats"]} for run in value["runs"].values()]
                window = value.get("evaluation_window", {})
                is_event = window.get("event_benchmark_convention") == "open to open"
                span = (f'<p>评估期 {esc(window["first_session"])} 至 {esc(window["last_session"])}'
                        + (' · 超额按两端开盘价计算' if is_event else '') + '</p>') if window else ''
                content.append(f'<details><summary>{esc(value["run_id"])} · {esc(value["data_class"])} · {esc(value["conclusion"])}</summary>'
                               + span
                               + listing(lines, [("arm", "分组"), ("slippage_bps_per_side", "单边成本 bps"),
                                                ("total_return", "净收益"), ("excess_open_to_open" if is_event else "excess_return", "超额"),
                                                ("max_drawdown", "最大回撤"), ("total_turnover", "累计换手")])
                               + "</details>")
            content.append("<h2>模拟账本</h2><section>" + listing(view["paper_intents"], [
                ("id", "指令"), ("account_id", "账户"), ("status", "状态"), ("outcome", "回执与风控")]) + "</section>")
            content.append(f"<footer>任务与账本目录 {esc(root)}</footer></main></html>")
            self.response(200, "".join(content))

        def do_POST(self):
            if demo:
                self.response(405, "体验工作台支持查询。请用启动脚本重跑。")
                return
            if not self.guarded() or self.headers.get("Origin") not in (None, f"http://127.0.0.1:{self.server.server_port}"):
                self.response(403, "拒绝请求")
                return
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length < 4096:
                self.response(400, "无效请求")
                return
            query = parse_qs(self.rfile.read(length).decode("utf-8"))
            if query.get("csrf") != [token]:
                self.response(403, "拒绝请求")
                return
            from ios import SCOPE
            action = self.path.removeprefix("/")
            try:
                if action == "tick":
                    from bridge import configured_tick
                    result = configured_tick(root, offline=mode == "STANDALONE_MODE")
                elif action == "research":
                    result = store.enqueue(root, "discover", "discover:alphabet-2025q3", {"model": False})
                    result = {"id": result["id"], "state": result["state"]}
                elif action == "retry":
                    result = {"queued": store.retry(root, query["job"][0])}
                elif action == "approve":
                    result = {"approval": store.approve(root, query["job"][0], query["reviewer"][0])}
                else:
                    raise ValueError("未知操作")
            except (KeyError, ValueError) as exc:
                self.response(400, esc(exc))
                return
            run_id = now().strftime("%Y%m%dT%H%M%S") + "-web-" + secrets.token_hex(4)
            evidence(root, run_id, SCOPE["workflow"], result.get("state", "ok"),
                     {"web_action": action, "result": result}, device=device, mode=mode, fixture=device == "C")
            self.send_response(303)
            self.send_header("Location", "/")
            self.end_headers()

    return ThreadingHTTPServer(("127.0.0.1", port), Workbench)
