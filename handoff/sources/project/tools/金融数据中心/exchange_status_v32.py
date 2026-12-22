"""V3.2 03. Offline comparison only. Keep the two original financial-status snapshots immutable."""
from collections import Counter, defaultdict
from datetime import date, timedelta
from html import escape
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from center import M, sha, read, write, check, guard, external_output_lock
from nasdaq_status import locate, parse, SCOPE
from nasdaq_status_check import Grid, controls
from trial_risk_v32 import frame
from trial_v32 import task_check, csvfile, bind, record, clock
from verify_registration_v32 import OUT as BASE, REPORT as SOURCE, rows

CODE = Path(__file__).resolve()
OUT = BASE/('交易所变动-'+sha(CODE)[:12])
REPORT = OUT/'交易所变动复核.json'
FIN = 'Financial Status Changes'
BREAKS = {'Security Additions','Issue Deletions','Issue Suspensions'}
HEAD = '信号日 目录时间 永久ID 代码 目录名称 状态 前20席位 变动日 原状态 新状态 公告名称 原件 页内行 变动表收件 核对结果 同代码后续事项 目录至信号日变动'.split()
BOUND = 'be8d89c378b9f73e4d9121c283b9f79c86f8b60c1a7463830c1ce8b73bbe9c4b'


def history():
    pages, events, independent = {}, defaultdict(list), defaultdict(list)
    start = date(2024,1,1)
    for lo,hi in sorted([*SCOPE,('2026-12-12','2026-12-15')]):
        check(date.fromisoformat(lo)==start,'window gap')
        start = date.fromisoformat(hi)+timedelta(days=1)
        k,last,prev = 1,None,lo
        while last is None or k<=last:
            p,url = locate(lo,hi,k)
            meta = p.with_suffix('.json')
            info = read(meta)
            check(info['path']==str(p) and info['url']==url and sha(p)==info['sha256'],'receipt')
            clock(info['at'])
            src = p.read_text(encoding='utf-8-sig')
            last,data = parse(src,lo,hi,k,last)
            grid = Grid()
            grid.feed(src)
            check(grid.validate(k,last) and grid.data[1:]==[r[2:] for r in data],'parser mismatch')
            pages[p.name] = dict(**info,receipt=sha(meta),rows=len(data))
            for _,n,*cells in data:
                day,ticker,name,kind,_,old,new = cells
                check(day>=prev,'chronological order')
                prev = day
                events[ticker].append((day,kind,name,old,new,p.name,n))
            for j,cells in enumerate(grid.data[1:],1):
                if cells[3]==FIN:
                    independent[cells[1]].append((cells[0],cells[6],p.name,j))
            k+=1
    check(start==date(2026,12,16) and len(pages)==377 and sum(map(len,events.values()))==18702,'frozen extent')
    return pages, events, independent


def normalized(s):
    return re.sub(r'\s+',' ',s.replace(' - ',' ').strip()).casefold()


def classify(events,asof,status,name):
    prior = [e for e in events if e[0]<=asof]
    changes = [e for e in prior if e[1]==FIN]
    if not changes:
        return None,'窗口内未见状态变动',[]
    day = max(e[0] for e in changes)
    latest = [e for e in changes if e[0]==day]
    if len({e[2:5] for e in latest})>1:
        return None,'同日多条待核',latest
    ref = latest[0]
    extra = sorted(e for e in prior if e[0]>=day and e[1]!=FIN)
    if any(e[1] in BREAKS for e in extra):
        result = '有停牌、删除或新增记录，旧状态不沿用'
    elif normalized(ref[2])!=normalized(name):
        result = '名称或类别需另核'
    elif ref[4].split('-')[0]!=status:
        result = '同代码状态差异待核'
    elif any(e[1]=='Name/Symbol Changes' for e in extra):
        result = '状态吻合，另有名称或代码变动'
    else:
        result = '状态与名称吻合'
    return ref,result,extra


def describe(e):
    return ' '.join([e[0],e[1],e[4],e[5]+'#'+str(e[6])])


def replay(pages,events,pins):
    seats = rows(BASE/'逐席依据与风险.csv')
    selected = defaultdict(list)
    for seat in seats:
        selected[seat['信号日'],seat['永久ID']].append(seat)
    data,top,changes = [],[],[]
    snapshots = {}
    for line in ('long','short'):
        _,doc,_,pool = frame(line,pins)
        when,signal = doc['directory'],doc['signal']
        asof = when[:10]
        check(asof<=signal,'future directory')
        for t,item in sorted(pool.items()):
            sid,st,name = item['security_id'],item['financial_status'],item['directory_name']
            key = signal,sid
            check(key not in snapshots,'duplicate ID')
            snapshots[key] = item
            group = selected.get(key,[])
            label = '、'.join(x['榜单']+' #'+x['名次'] for x in group)
            ref,result,extra = classify(events[t],asof,st,name)
            gap = sorted(e for e in events[t] if asof<e[0]<=signal)
            fields = [ref[0],ref[3],ref[4],ref[2],ref[5],ref[6],pages[ref[5]]['at']] if ref else ['']*7
            row = [signal,when,sid,t,name,st,label,*fields,result,' | '.join(map(describe,extra)),' | '.join(map(describe,gap))]
            data.append(row)
            for seat in group:
                check((seat['状态'],seat['代码'],seat['目录时间'])==(st,t,when),'seat')
                top.append(row[:6]+[seat['榜单']+' #'+seat['名次']]+row[7:])
    check(len(top)==len(seats)==100 and len(data)==5283,'population')
    for row in top:
        if row[0]!='2026-11-30':continue
        later = snapshots.get(('2026-12-15',row[2]))
        if later is None or later['symbol']!=row[3] or later['financial_status']==row[5]:continue
        matches = [e for e in events[row[3]] if row[0]<e[0]<='2026-12-15' and e[1]==FIN]
        check(len(matches)==1,'follow-up event count')
        e, = matches
        check(e[3].split('-')[0]==row[5] and e[4].split('-')[0]==later['financial_status']
              and normalized(e[2])==normalized(later['directory_name'])==normalized(row[4]),'follow-up evidence')
        changes.append([row[2],row[3],row[6],row[0],row[5],e[0],e[4],'2026-12-15',later['financial_status'],e[5],e[6],pages[e[5]]['at']])
    return data,top,changes


def independently_check(tmp,independent):
    full = rows(tmp/'全池状态.csv')
    top = rows(tmp/'前20状态.csv')
    original = rows(BASE/'逐席依据与风险.csv')
    def seat_key(x):
        return (x['信号日'],x['永久ID'],x['代码'],x['状态'],x['目录时间'])
    check(Counter(seat_key(r)+(r['前20席位'],) for r in top)==
          Counter(seat_key(r)+(r['榜单']+' #'+r['名次'],) for r in original),'all seats')
    for r in full:
        choices = sorted(c for c in independent[r['代码']] if c[0]<=r['目录时间'][:10])
        if not choices:
            check(not r['变动日'] and r['核对结果']=='窗口内未见状态变动','no entry')
        elif r['变动日']:
            check(choices[-1][0]==r['变动日'] and (r['变动日'],r['新状态'],r['原件'],int(r['页内行'])) in choices,'latest event')
        else:
            check(r['核对结果']=='同日多条待核' and choices[-1][0]==choices[-2][0],'ambiguous')
    alerts = [x for x in top if x['状态']!='N']
    check(Counter(x['状态'] for x in alerts)=={'D':13,'E':2} and
          all(x['新状态'].startswith(x['状态']+'-') and x['核对结果'].startswith('状态') for x in alerts),'alerts')
    check(all(not r['目录至信号日变动'] for r in top),'seat gap')
    later = rows(tmp/'后续变动.csv')
    check({(r['代码'],r['变动日'],r['后续状态']) for r in later}==
          {('NWTG','2026-12-04','N'),('ATER','2026-12-08','N')} and len(later)==2,'later')
    check(any(x['代码']=='CODX' and x['状态']=='N' and '旧状态不沿用' in x['核对结果'] for x in top),'relisting')
    return dict(alerts=dict(Counter(x['状态'] for x in alerts)),pool=dict(Counter(x['核对结果'] for x in full)),
                top=dict(Counter(x['核对结果'] for x in top)),gap=sum(bool(x['目录至信号日变动']) for x in full))


def run():
    task_check()
    guard(OUT,2<<30)
    pins = {}
    bind(SOURCE,BOUND,pins)
    for k,v in read(SOURCE)['files'].items():bind(BASE/k,v,pins)
    controls()
    pages,events,independent = history()
    data,top,changes = replay(pages,events,pins)
    with TemporaryDirectory(dir=BASE) as td:
        tmp = Path(td)/'result'
        tmp.mkdir()
        csvfile(tmp/'全池状态.csv',[HEAD]+data)
        csvfile(tmp/'前20状态.csv',[HEAD]+top)
        csvfile(tmp/'后续变动.csv',['永久ID 代码 前20席位 信号日 原状态 变动日 变动后 复查日 后续状态 原件 页内行 收件'.split()]+changes)
        stats = independently_check(tmp,independent)
        print(stats)
        page = view(top,changes,pages)
        (tmp/'状态变动.html').write_text(page)
        proof = dict(code=sha(CODE),grade='C',formal=False,returns_read=False,inputs=pins,pages=pages,
                     scope='同源交易所表事后核对，不推断连续身份、可交易性、当时已知或正式资格。不回填，不改变排名。',
                     stats=stats,files={p.name:sha(p) for p in sorted(tmp.iterdir())})
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(all(sha(OUT/k)==v for k,v in proof['files'].items()) and read(REPORT)==proof,'readback')
        record('03',REPORT)
        print(REPORT,sha(REPORT))

def view(top,changes,pages):
    parts = ['''<!doctype html><html lang="zh-CN"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>交易所状态复核</title>
<style>body{max-width:1100px;margin:3% auto;padding:0 1em;font:16px/1.65 system-ui;color:#123644;background:#f3f7f6}
h1,h2{line-height:1.25}section{overflow:auto}table{background:white;border-collapse:collapse;width:100%}
th,td{padding:.55em;text-align:left;border-bottom:1px solid #d2e2e0;white-space:nowrap}th{background:#daece9}
a{color:#006456}strong{color:#88430b}p{max-width:62em}</style>
<h1>五榜前 20 的交易所状态复核</h1>
<p>2026 年 11 月 30 日长线试排使用 11 月 27 日目录，12 月 15 日短线试排使用当天目录。
100 个席位中，13 席标 D（未满足持续上市要求），2 席标 E（未按期提交申报）。提示本身不代表停牌或退市。</p>
<p><a href="../前20登记与风险.html">原榜登记</a>　<a href="前20状态.csv">100 席核对</a>　
<a href="全池状态.csv">全池 5,283 个观察键</a>　<a href="后续变动.csv">后续变动</a>　<a href="交易所变动复核.json">原件索引</a></p>
<h2>先看原榜的 15 个风险提示</h2><p>日期指交易所变动表中的生效日。原页保存在 T7，行号从表头下第一行算起。</p>''']
    def table(headers,items):
        parts.append('<section><table><tr>'+''.join('<th>'+x+'</th>' for x in headers.split())+'<th>原页</th></tr>')
        for fields,p,n in items:
            path = Path(pages[p]['path'])
            parts.append('<tr>'+''.join('<td>'+escape(str(x))+'</td>' for x in fields)+
                         '<td><a href="'+escape(path.as_uri())+'">第 '+str(n)+' 行</a></td></tr>')
        parts.append('</table></section>')
    table('原榜 代码 状态 生效日 复核',[( [r[6],r[3],r[5],r[7],r[14]],r[11],r[12]) for r in top if r[5]!='N'])
    parts.append('<h2>长线原榜之后的两次变化</h2><p>同一永久 ID 在 12 月 15 日目录显示 N。保留 11 月档案中的 D，不把新状态写回旧榜。</p>')
    table('代码 原状态 变动日 新状态', [([r[1],r[4],r[5],r[6]],r[9],r[10]) for r in changes])
    parts.append('''<h2>为什么不能只按代码沿用上一次变动</h2>
<p><strong>CODX</strong> 早期有 D 记录，2026 年 1 月 14 日有暂停记录，3 月 11 日有重新新增记录。12 月 15 日目录为 N。
两段之间的可交易性、证券连续性需另核。</p>
<p>这是 07T 的 C 级事后核查。两份资料均来自 Nasdaq，不能证明独立来源、当时已收到、预测价值或具备交易资格。
变动表覆盖 2024 年 1 月 1 日至 2026 年 12 月 15 日，窗口中没有变动不等于已验证正常。</p></html>''')
    return ''.join(parts)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()
