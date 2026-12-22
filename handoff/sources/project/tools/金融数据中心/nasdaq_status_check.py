"""Independent full-page replay of Nasdaq Security Status Updates. No eligibility inference."""
from collections import Counter
from datetime import date,datetime
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlsplit,parse_qs
import argparse
from center import M,V,check,guard,read,sha,external_output_lock
from evidence import save_new
from governance import PLAN,RULE,WORK
from nasdaq_status import OUT as NS,SCOPE,FIELDS,RAW,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'交易所证券状态复核'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='从页面标签独立复读每个单元格和前后页对应关系。保留每个同日重复事件及未验收范围。',
    判断规则='独立解析 HTML 标签和浏览器链接。页数与记录逐项核对，时区明确，日期落在公布窗口内，保留同一证券同一天不同事件。',
    输出='逐窗口覆盖、重复、重叠和原始来源。每个窗口单独具备实物才出回执。',
    独立验收='多余列、漏页、首末页倒置、文字变更均不通过。无公告对应不能视为真实没有事件。')
class Grid(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.ready=False;self.tables=0;self.page=False;self.here='';self.cell=None
        self.link=None;self.prev=None;self.next=None;self.last=None
        self.data=[];self.row=None
    def handle_starttag(self,t,attrs):
        a=dict(attrs)
        if a.get('id')=='ResultsGrid':self.ready=True
        if not self.ready:return
        if t=='table':self.tables+=1
        elif t=='tr':self.row=[]
        elif t in ('th','td'):self.cell=''
        elif t=='span' and 'pgntn-crrnt' in a.get('class','').split():self.page=True
        elif t=='a' and 'pgntn-ctrl' in a.get('class','').split():
            self.link=int(parse_qs(urlsplit(a['href']).query)['page'][0])
    def handle_data(self,s):
        if self.cell is not None:self.cell+=s
        if self.page:self.here+=s
        if self.link:
            if 'Previous' in s:self.prev=self.link
            if 'Next' in s:self.next=self.link
            if 'Last' in s:self.last=self.link
    def handle_endtag(self,t):
        if not self.ready:return
        if t in ('td','th'):
            self.row.append(self.cell.strip());self.cell=None
        elif t=='tr':
            self.data.append(self.row);self.row=None
        elif t=='span':self.page=False
        elif t=='a':self.link=None
    def validate(self,k,n):
        return self.tables==1 and self.data[0]==FIELDS and all(len(row)==7 for row in self.data) and self.here.strip()==str(k) and (
            self.prev,self.next,self.last)==(k-1 if k>1 else None,k+1 if k<n else None,n if k<n else None)
def controls():
    g=Grid()
    g.feed('<div id="ResultsGrid"><table><tr><th>'+'</th><th>'.join(FIELDS)+'</th></tr></table><span class="pgntn-crrnt">1</span>')
    check(g.validate(1,1) and not g.validate(1,2) and not g.validate(2,2),'页码反例')
    g.data.append(['']*8)
    check(not g.validate(1,1),'列数反例')
    return 4
def replay(lo,hi):
    guard(OUT)
    file=NS/(lo+'.json')
    cfg=read(NS/'规则.json')
    window=read(file)
    pages=window['pages']
    check(cfg['plan']==sha(PLAN) and cfg['script']==sha(SCRIPT.with_name('nasdaq_status.py')) and cfg['rule']==RULE and cfg['snapshot']==V
        and window['binding']==sha(NS/'规则.json') and [lo,hi] in cfg['windows'] and window['start']==lo and window['stop']==hi,'窗口')
    entries=[]
    for k,doc in enumerate(pages,1):
        p=Path(doc['file'])
        origin=p.with_suffix('.json')
        info=read(origin)
        u=urlsplit(info['url'])
        check((u.scheme,u.netloc,u.path)==('https','www.nasdaqtrader.com','/Trader.aspx') and parse_qs(u.query)==dict(
            id=['nasdaq-security-status-updates'],page=[str(k)],**{'from':[date.fromisoformat(lo).strftime('%m/%d/%Y')],'to':[date.fromisoformat(hi).strftime('%m/%d/%Y')]}),'窗口来源')
        check(p.parent==RAW and p.is_file() and info['path']==doc['file'] and doc['page']==k and
            sha(p)==doc['sha256']==info['sha256'] and sha(origin)==doc['proof'] and info['at']==doc['fetched'] and
            datetime.fromisoformat(info['at']).utcoffset() is not None,'原件')
        g=Grid()
        g.feed(p.read_text(encoding='utf-8-sig'));g.close()
        check(g.validate(k,len(pages)) and doc['rows']==len(g.data)-1 and doc['rows']>0,'页面不完整 '+p.name)
        for n,row in enumerate(g.data[1:],1):entries.append([k,n]+row)
    dates=[r[2] for r in entries]
    stats=Counter(r[5] for r in entries)
    check(entries==window['records'] and stats==window['stats'] and dates==sorted(dates) and lo<=dates[0]<=dates[-1]<=hi,'覆盖')
    stats2=Counter(tuple(r[2:]) for r in entries)
    evidence=dict(plan=sha(PLAN),version=RULE,snapshot=V,script=sha(SCRIPT),policy=POLICY,controls=controls(),window=sha(file),
        pages=len(pages),rows=len(entries),earliest=dates[0],latest=dates[-1],types=stats,dates=len(set(dates)),symbols=len({r[3] for r in entries}),
        repeated=len(entries)-len(stats2),multiple=len(entries)-len({tuple(r[2:4]) for r in entries}),eligible=False)
    OUT.mkdir(parents=True,exist_ok=True)
    f=OUT/(lo+'.json')
    print(f,save_new(f,evidence),evidence['rows'],evidence['dates'],evidence['repeated'],evidence['multiple'],flush=True)
    return entries
def run(n):
    check(1<=n<=len(SCOPE),'窗口')
    for i in range(n):replay(*SCOPE[i])
if __name__=='__main__':
    a=argparse.ArgumentParser()
    a.add_argument('--windows',type=int,default=len(SCOPE))
    with external_output_lock(M/'交易所状态复核.lock'):run(a.parse_args().windows)
