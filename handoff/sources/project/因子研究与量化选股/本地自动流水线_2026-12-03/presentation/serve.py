"""Local, read-only view of an atomic scheduler status.json snapshot."""
import argparse
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from urllib.parse import urlsplit

STAGE='calculation_correctness_only'
STATES=dict(pending='等待',running='计算中',checking='检查中',passed='检查通过',failed='失败',
            blocked='受阻',paused='暂停',interrupted='中断',reused='已复用')
METRICS={'calculated':'计算完成','check_passed':'检查通过','reused':'复用结果'}
EMPTY='未上报'
LIMIT=8<<20
STYLE="""
:root{color-scheme:light;--ink:#142826;--muted:#506563;--line:#ccdbd4;--paper:#fbfdfb;--accent:#11684c}
*{box-sizing:border-box}body{margin:0;background:#edf4ef;color:var(--ink);font:16px/1.55 -apple-system,BlinkMacSystemFont,"PingFang SC",sans-serif}
main{max-width:1088px;margin:auto;padding:48px 26px 56px}header{display:flex;gap:24px;justify-content:space-between;align-items:end;margin-bottom:24px}
h1{font-size:clamp(27px,4vw,41px);line-height:1.18;margin:0 0 10px;font-weight:690}
h2{font-size:19px;margin:0 0 14px}p{margin:0;color:var(--muted)}time{font:13px ui-monospace,monospace;color:var(--muted);overflow-wrap:anywhere}
section{margin-top:16px;padding:19px;background:var(--paper);border:1px solid var(--line);border-radius:14px}
.cards{display:grid;gap:12px;grid-template-columns:repeat(3,minmax(0,1fr));margin:0}.cards div{background:#e8f2ec;border-top:3px solid #539b7d;padding:13px 16px;border-radius:8px}
dt{font-size:14px;color:var(--muted)}dd{margin:0;font-weight:680;font-size:clamp(20px,3vw,31px);color:var(--accent);font-variant-numeric:tabular-nums}
.grid{display:grid;gap:16px;grid-template-columns:repeat(2,minmax(0,1fr))}.grid section{margin-top:16px}
.table-wrap{overflow:auto}table{width:100%;border-collapse:collapse;text-align:left;font-variant-numeric:tabular-nums}
th{color:var(--muted);font-size:13px;font-weight:620}th,td{padding:9px 11px;border-bottom:1px solid var(--line);vertical-align:top;overflow-wrap:anywhere}
tbody tr:last-child td{border-bottom:none}ul{margin:0;padding-left:21px}li{padding:4px 0;overflow-wrap:anywhere}.warning{border-left:4px solid #b35b36}
@media(max-width:680px){main{padding:28px 13px}header{display:block}time{display:block;margin-top:8px}.grid{display:block}section{padding:14px}}
"""


def mapping(data):
    return data if isinstance(data,dict) else {}


def scalar(x):
    if x is None:
        return EMPTY
    if isinstance(x,bool):
        return '是' if x else '否'
    if isinstance(x,int):
        return f'{x:,}'
    return str(x)


def text(x):
    if isinstance(x,list):
        return ' · '.join(text(i) for i in x) or '—'
    if isinstance(x,dict):
        return ' · '.join(f'{escape(str(k))} {text(v)}' for k,v in x.items()) or '—'
    return escape(scalar(x))


def count(counts,name):
    aliases={'calculated':('calculated','calculation_completed','computed'),
             'check_passed':('check_passed','checked_passed','passed'),'reused':('reused',)}
    for key in aliases.get(name,(name,)):
        value=counts.get(key)
        if type(value) is int and value>=0:
            return text(value)
    return EMPTY


def table(headers,rows):
    if not rows:
        return '<p>暂未上报明细</p>'
    head=''.join(f'<th scope="col">{escape(v)}</th>' for v in headers)
    lines=''.join('<tr>'+''.join(f'<td>{v}</td>' for v in row)+'</tr>' for row in rows)
    return f'<div class="table-wrap"><table><thead><tr>{head}</tr></thead><tbody>{lines}</tbody></table></div>'


def records(value):
    if isinstance(value,list):
        return value
    if isinstance(value,dict):
        return [{'id':k,**v} if isinstance(v,dict) else {'id':k,'detail':v} for k,v in value.items()]
    return []


def task_rows(data):
    result=[]
    for value in records(data):
        row=mapping(value)
        status=row.get('state',row.get('status'))
        details=row.get('reason',row.get('detail'))
        if details is None:
            details={k:row[k] for k in ('phase','pid','attempt','resource_class','dependencies') if k in row}
        result.append((text(row.get('id',row.get('task_id',value if not row else None))),
                       text(row.get('family')),text(STATES.get(status,status) if isinstance(status,str) else status),
                       text(details)))
    return result


def render(snapshot=None,error=None):
    if error:
        content=f'<section class="warning"><h2>状态快照不可用</h2><p>{text(error)}</p></section>'
        timestamp=EMPTY
        operating=EMPTY
    else:
        counts=mapping(snapshot['counts'])
        timestamp=text(snapshot['updated_at'])
        operating='调度已暂停' if snapshot.get('paused') is True else '调度未暂停' if snapshot.get('paused') is False else EMPTY
        cards=''.join(f'<div><dt>{label}</dt><dd>{count(counts,key)}</dd></div>' for key,label in METRICS.items())
        families=[]
        for record in records(snapshot['families']):
            row=mapping(record)
            name=row.get('id',row.get('family'))
            family_counts=mapping(row.get('counts',row))
            families.append((text(name),*(count(family_counts,k) for k in METRICS),
                             count(family_counts,'pending'),count(family_counts,'blocked')))
        state_rows=[(text(label),count(counts,state)) for state,label in STATES.items()]
        active=task_rows(snapshot['active_tasks'])
        queued=task_rows(snapshot.get('queued_tasks',snapshot.get('queue')))
        issues=snapshot['issues']
        issues_markup=('<ul>'+''.join(f'<li>{text(x)}</li>' for x in issues)+'</ul>' if issues else '<p>当前快照无异常</p>')
        resources=mapping(snapshot.get('resources',snapshot.get('resource_limits')))
        versions={'状态格式版本':snapshot['schema_version'],**mapping(snapshot.get('versions',snapshot.get('version_pins')))}
        content=f'''<section aria-label="里程碑"><dl class="cards">{cards}</dl></section>
<section><h2>任务族</h2>{table(['任务族',*METRICS.values(),'等待','受阻'],families)}</section>
<div class="grid"><section><h2>队列状态</h2>{table(['状态','任务数'],state_rows)}</section>
<section><h2>异常与受阻原因</h2>{issues_markup}</section></div>
<section><h2>当前运行与检查</h2>{table(['任务','任务族','状态','明细'],active)}</section>
<section><h2>待处理队列</h2>{table(['任务','任务族','状态','明细'],queued)}</section>
<div class="grid"><section><h2>资源</h2>{table(['项目','数值'],[(text(k),text(v)) for k,v in resources.items()])}</section>
<section><h2>版本</h2>{table(['项目','版本'],[(text(k),text(v)) for k,v in versions.items()])}</section></div>'''
    return f'''<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><meta http-equiv="refresh" content="10">
<title>因子流水线进度</title><style>{STYLE}</style></head><body><main><header><div><h1>因子流水线进度</h1>
<p>计算正确性阶段 · 本地只读 · {operating}</p></div><time>快照更新时间 {timestamp}</time></header>{content}</main></body></html>'''


def load_status(path):
    with path.open('rb') as f:
        raw=f.read(LIMIT+1)
    if len(raw)>LIMIT:
        raise ValueError('状态文件超过读取上限')
    doc=json.loads(raw)
    required={'schema_version','stage','updated_at','counts','families','active_tasks','issues'}
    if not isinstance(doc,dict) or not required<=doc.keys() or type(doc.get('schema_version')) is not int or doc['schema_version']!=1:
        raise ValueError('状态快照结构或版本不受支持')
    if doc['stage']!=STAGE or doc.get('efficacy_authorized',False) is not False:
        raise ValueError('此页面仅识别计算正确性阶段')
    if not (isinstance(doc['updated_at'],str) and isinstance(doc['counts'],dict)
            and isinstance(doc['families'],(dict,list)) and isinstance(doc['active_tasks'],(dict,list))
            and isinstance(doc['issues'],list)):
        raise ValueError('状态快照包含无效字段类型')
    return doc


def handler_for(status_path):
    class Handler(BaseHTTPRequestHandler):
        def serve_page(self,head=False):
            if urlsplit(self.path).path!='/':
                self.send_error(404)
                return
            try:
                html=render(load_status(status_path)); status=200
            except FileNotFoundError:
                html=render(error='等待调度器生成首份状态快照。'); status=503
            except (OSError,ValueError):
                html=render(error='暂时无法读取或解析计算阶段的状态快照。'); status=503
            body=html.encode()
            self.send_response(status)
            self.send_header('Content-Type','text/html; charset=utf-8')
            self.send_header('Content-Length',str(len(body)))
            self.send_header('Cache-Control','no-store')
            self.send_header('X-Content-Type-Options','nosniff')
            self.send_header('Content-Security-Policy',"default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
            self.end_headers()
            if not head:
                self.wfile.write(body)

        def do_GET(self):
            self.serve_page()

        def do_HEAD(self):
            self.serve_page(head=True)

        def deny(self):
            self.send_response(405)
            self.send_header('Allow','GET, HEAD')
            self.send_header('Content-Length','0')
            self.end_headers()

        do_POST=do_PUT=do_PATCH=do_DELETE=deny

    return Handler


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--status-file',type=Path,required=True)
    parser.add_argument('--port',type=int,default=8765)
    args=parser.parse_args()
    with ThreadingHTTPServer(('127.0.0.1',args.port),handler_for(args.status_file.resolve())) as http:
        print(f'http://127.0.0.1:{http.server_port}/',flush=True)
        try:
            http.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__=='__main__':
    main()
