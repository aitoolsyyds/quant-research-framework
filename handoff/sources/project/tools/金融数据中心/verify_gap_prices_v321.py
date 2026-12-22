"""Rebuild original ROC and inspect all observed quote variants as a boundary test only."""
from collections import Counter,defaultdict
from decimal import Decimal as D,getcontext
from pathlib import Path
from html import unescape,escape
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import re,json,os
from center import M,guard,sha,check,read,write,external_output_lock
from trial_v32 import record,task_check,csvfile
from verify_trial_v32 import rows
from show_trial_v32 import TestLinks
from gap_prices_v321 import CODE as SOURCE,PUBLIC,BOARD,REPORT,OUT,RAW,RECEIPT,PACKAGE,TAPE,KEYS,START,DAY,CAPTURE,REG
from close_tape_v321b import PAGE as R3
getcontext().prec=50
CODE=Path(__file__).resolve()
DEST=OUT/('复验-'+sha(CODE)[:12])
PROOF=DEST/'交叉复验.json'
PAGE=DEST/'末日缺口.html'

def sec(doc):
    check(sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','submissions')
    with ZipFile(PACKAGE) as z:
        for t,e in doc['evidence'].items():
            row=json.loads(z.read('CIK'+e['cik']+'.json'))['filings']['recent']
            j=row['accessionNumber'].index(e['accession'])
            check(row['acceptanceDateTime'][j]==e['accepted'] and row['primaryDocument'][j]==Path(e['relative']).name,'clock')
            body=(RAW/e['relative']).read_text(errors='replace')
            entries=re.findall(r'<tr\b[^>]*>(.*?)</tr>',body,re.I|re.S)
            cells=[' '.join(unescape(re.sub('<[^>]+>',' ',s)).split()) for s in entries]
            stock,=[s for s in cells if re.search(r'\b'+t+r' (?:The )?Nasdaq ',s)]
            check(stock.startswith('Common Stock' if t=='JBIO' else 'Class A ordinary shares'),'class')
            if t!='JBIO':
                u,=[s for s in cells if e['unit']+' ' in s and 'Nasdaq' in s]
                derivative,=[s for s in cells if e['other']+' ' in s and 'Nasdaq' in s]
                check(u.startswith('Units,') and ('right' if t=='SHOT' else 'warrant') in derivative.lower(),'offering units')

def public():
    x=read(PUBLIC)
    old=read(PUBLIC.parent/'21只价格公开页摘数.json')
    check(x['lower']==old['lower'] and x['upper']==old['upper'],'retrieval')
    changed=[]
    parsed={}
    for a,b in zip(old['data'],x['data'],strict=True):
        if a!=b:
            check(a['summary']['c']=='' and b['source']=='ce' and b['summary']['source_line']==20 and D(b['summary']['c'])>0,'line fix')
            a['summary']['c']=b['summary']['c']
            a['summary']['source_line']=20
            check(a==b,'other changes')
            changed.append(a['t'])
        t=b['t']
        src=b['source']
        if 'summary' in b:parsed[t,src,'页首显示',DAY]=b['summary']['c'],'',b['url']
        for r in b['points']:
            parsed[t,src,'历史行',r['d']]=r['c'],r['vol'],b['url']
    check(set(changed)=={'JBIO','OBA','IRHO','VLOS'} and len(x['data'])==42,'correction scope')
    refs=rows(OUT/'页面价格线索.csv')
    check(len(refs)==len(parsed)==93,'count')
    for r in refs:
        key=r['代码'],r['来源'],r['位置'],r['日期']
        check(parsed[key]==(r['价格'],r['页面成交量'],r['链接']),'visible price')
    return parsed

def replay(td):
    task_check()
    doc=read(REPORT)
    check(sha(REPORT)=='feabb75727f03d6c73aa7f6742b7f6a3576a5827dffe61b954dd1d2d7296e262' and sha(SOURCE)==doc['code'],'input')
    for k,h in doc['pins'].items():check(sha(Path(k))==h,'source '+k)
    for n,h in doc['files'].items():check(sha(OUT/n)==h,n)
    sec(doc)
    parsed=public()
    pages=read(CAPTURE)['pages']
    def prices(d):return {r['ticker']:D(r['close']) for r in rows(Path(pages[d]['path']))}
    a,b=prices(START),prices(DAY)
    top={}
    thresholds=[]
    for ascending,k in enumerate(KEYS):
        src=rows(TAPE/(k+'.csv'))
        valid=[r for r in src if r['名次']]
        check(len(valid)==2492 and len(src)==2636,'membership')
        result={}
        for r in valid:
            t=r['代码']
            v=(b[t]-a[t])*100/a[t]
            check(abs(v-D(r['ROC10%']))<=D('0.0000000051'),'ROC')
            result[t]=v
        order=sorted(sorted(valid,key=lambda r:r['永久ID']),key=lambda r:result[r['代码']],reverse=not ascending)
        check(valid==order and all(int(x['名次'])==i for i,x in enumerate(valid,1)),'rank')
        top[k]=[r['代码'] for r in valid[:20]]
        thresholds.append(result[top[k][-1]])
        known=set(result)
    targets={r['代码']:r for r in rows(OUT/'末日逐股.csv')}
    checks={r['代码']:r for r in rows(REG.parent/'全池登记线索.csv') if r['信号日']==DAY}
    check(len(targets)==21 and not known.intersection(targets) and set(targets)=={r['代码'] for r in rows(TAPE/'缺口逐股.csv') if r['按报价缺口分组']=='仅末日'},'isolated')
    cases=['代码 来源 位置 日期 价格 起点供应商收盘 已见价格变动百分比 是否达到追涨第20名 是否达到反转第20名'.split()]
    ranges=defaultdict(list)
    for (t,k,kind,d),(c,v,url) in parsed.items():
        if d!=DAY:continue
        check(t not in b and a[t]==D(targets[t]['起点收盘']) and targets[t]['永久ID']==checks[t]['永久ID'],'key')
        roc=(D(c)/a[t]-1)*100
        ranges[t].append(roc)
        cases.append([t,k,kind,d,c,str(a[t]),float(roc),int(roc>=thresholds[0]),int(roc<=thresholds[1])])
    check(ranges.keys()==targets.keys() and len(cases)==39,'price set')
    check(not any(x[-1] or x[-2] for x in cases[1:]) and all(r['触及原前20边界']=='0' for r in targets.values()),'priority')
    check(all(thresholds[1]<min(v)<=max(v)<thresholds[0] for v in ranges.values()),'edges')
    for t in targets:
        cnt=sum((t,k,'历史行',DAY) in parsed for k in ('ce','sa'))
        check(int(targets[t]['末日逐日报价页数'])==cnt,'source count')
    csvfile(td/'全部可见价格边界检查.csv',cases)
    render(td,targets,ranges,thresholds,parsed)
    return dict(code=sha(CODE),report=sha(REPORT),grade='C',formal=False,returns_read=False,numbers=len(cases)-1,
        held=len(targets),title_documents=len(doc['evidence']),counts=dict(Counter(r['末日逐日报价页数'] for r in targets.values())),
        min_pct=float(min(min(s) for s in ranges.values())),max_pct=float(max(max(s) for s in ranges.values())),
        edges=list(map(float,thresholds)),touch=0,files={p.name:sha(p) for p in td.iterdir()})

def render(td,targets,ranges,edges,parsed):
    link=os.path.relpath(R3,DEST)
    lines=[f'''<!DOCTYPE html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>12 月 15 日缺失报价核对</title><style>body{{font:16px/1.7 system-ui;max-width:1100px;margin:3% auto;background:#f6f7f4;color:#183136;padding:0 16px}}h1{{line-height:1.25}}a,small{{color:#096653}}.wrap{{overflow:auto}}table{{background:white;border-collapse:collapse;min-width:900px;width:100%;font-size:14px}}td,th{{padding:9px 10px;text-align:left;border-bottom:1px solid #dbe4df}}th{{background:#123636;color:white}}p{{max-width:58em}}b{{color:#92471b}}</style>
<small>Nasdaq　2026-12-15　07T 第三次收件　C 级试排</small>
<h1>只缺末日行情的 21 只股票</h1>
<p><b>所有股票继续暂缓评分。</b> 按已见的 38 个价格逐个检验，均未触及原追涨第 20 名的 {edges[0]:.2f}% 或反转第 20 名的 {edges[1]:.2f}%。该结论限于这批价格，无法推断其他缺价股票或未来更新后的排名。原榜每个方向仍为 2,492 / 2,636。</p>
<p>表中只列历史行的收盘价。另有 11 只只见页首显示，单独用于敏感性检查。页首可能沿用较早价格。不同页面可能共用行情来源。不能把它们当作已核实的交易所官方收盘价。</p>
<p>JBIO 两页 12 月 14 日均为 17.56 美元。12 月 15 日历史行分别为 17.445 和 17.45 美元，另有盘末页首显示 17.39 美元。VLOS 两页历史行相差 0.02 美元。FACT、OACC、SHOT 的 SEC 封面分别列出普通股和单位，仍须独立核查当日资格。</p>
<p><a href="{link}">回到短线双榜</a> · <a href="../末日逐股.csv">身份和登记</a> · <a href="../页面价格线索.csv">页面证据</a> · <a href="全部可见价格边界检查.csv">全部价格检验</a></p>
<div class="wrap"><table><thead><tr><th>代码</th><th>12 月 1 日收盘</th><th>ChartExchange</th><th>Stock Analysis</th><th>核对状态</th><th>各价格对应的变化范围</th><th>登记</th></tr></thead><tbody>''']
    for t,r in targets.items():
        cells=[t,r['起点收盘']]
        for k in ('ce','sa'):
            p=parsed.get((t,k,'历史行',DAY))
            cells.append(p[0] if p else '未见')
        v=ranges[t]
        text=f'{min(v):+.2f}%' if min(v)==max(v) else f'{min(v):+.2f}% 至 {max(v):+.2f}%'
        cells.extend([r['历史行核对'],text])
        check(r['SEC链接'].startswith('https://www.sec.gov/Archives/edgar/data/'),'url')
        lines.append('<tr>'+''.join('<td>'+escape(x)+'</td>' for x in cells)+'<td><a href="'+escape(r['SEC链接'])+'">SEC</a></td></tr>')
    lines.append('</tbody></table></div><p>参考价格没有写入原始输入、正式观察或候选池。表中“未见”只指本次查阅的可见行。数据供研究核对。</p></html>')
    s='\n'.join(lines)
    (td/PAGE.name).write_text(s,encoding='utf8')
    links=TestLinks()
    links.feed(s)
    check(s.count('<td>')==147 and len(links.links)==25,'page')
    for u in links.links:
        if not u.startswith('https:'):check((td/u).is_file() if not u.startswith('..') else (DEST/u).resolve().is_file(),'link')
if __name__=='__main__':
    guard(DEST,4<<30)
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=OUT) as tmp:
        td=Path(tmp)
        result=replay(td)
        write(td/PROOF.name,result)
        if not DEST.exists():td.rename(DEST)
        check(read(PROOF)==result and all(sha(DEST/k)==v for k,v in result['files'].items()),'stored')
        record('03',PROOF)
        print(PAGE,sha(PROOF),result)
