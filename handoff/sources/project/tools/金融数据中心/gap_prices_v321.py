"""Disclosure and public price diagnostics for R3 end-only gaps. No prices admitted."""
from collections import Counter,defaultdict
from fractions import Fraction as F
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from zipfile import ZipFile
import re,os
from center import O,M,read,write,sha,guard,check,external_output_lock
from trial_v32 import bind,task_check,record,clock,csvfile
from third_trial_v321 import REG,OUT as BOARD,CAPTURE,SNAP3,DAY
from close_tape_v321b import OUT as TAPE,REPORT as BASE,KEYS,START,REASON
from verify_close_tape_v321 import PROOF
from registration_pool_v32 import RAW,PACKAGE,RECEIPT,clean,filings,verify_doc
from watch_actions_dec16 import records
from verify_trial_v32 import rows
from kibot_reference import LEDGER

CODE=Path(__file__).resolve()
OUT=BOARD/('末日证据-'+sha(CODE)[:12])
REPORT=OUT/'末日报价与登记.json'
PUBLIC=O/'01_原始数据源/其他已授权验证来源/20261216-watch-r3-prices/21只价格公开页摘数-v2.json'
EVIDENCE={
 'FACT':('FACTW','2889d77545e9d7cae13f48d8967959adf7461f13af09e96b7b92bc7809d67a49'),
 'SHOT':('SHOTR','e91711876838bf2f0324baed9b4e93bfcb218195b5f88af6debf93d229d807cb'),
 'OACC':('OACCW','545a802df8f60f96721de08bd72febf3a900895e9d14e99b47a89c4e68bda7cc'),
 'JBIO':('','09abb10394874e4726d4d5d9bd71aaf82b23db83702b375345be364f0f064933')}

def originals(pins,reg):
    details={}
    bind(RECEIPT,sha(RECEIPT),pins)
    with ZipFile(PACKAGE) as z:
        for t,(extra,digest) in EVIDENCE.items():
            cik=reg[t]['CIK']
            a=next(a for a in filings(z,cik,('10-Q','8-K')) if '2026-10-01'<=a[3]<=DAY)
            rel=str(int(cik))+'/'+a[0].replace('-','')+'/'+a[6]
            p=RAW/rel
            info=verify_doc(rel)
            bind(p,digest,pins)
            bind(p.with_suffix('.htm.json'),info['receipt'],pins)
            text=clean(p.read_text(errors='replace'))
            ix=text.index('Trading Symbol')
            s=text[ix:ix+675]
            check(cik in text[:340] and a[5][:10]<=DAY and re.search(r'\b'+t+r' (The )?Nasdaq ',s),'SEC '+t)
            if extra:
                check(s.index(t+'U ')<s.index('Class A ordinary shares')<s.index(' '+t+' ')<s.index(extra+' '),'separate classes '+t)
            else:check('Common Stock, par value $0.0001 per share JBIO The Nasdaq Capital Market' in s,'common')
            details[t]=dict(relative=rel,cik=cik,accession=a[0],accepted=a[5],receipt=info['at'],url=read(p.with_suffix('.htm.json'))['url'],
                 unit=t+'U' if extra else '',other=extra)
    return details

def run(td):
    import json
    task_check()
    pins={}
    for p,h in [(BASE,'77093e49cad72f0a48b5b567a82690428fc6d730f8e63aa247a11b5201621920'),
      (PROOF,'95f808a108e90badf160c5aa19588ba6f65cae46882b94158543e3d90457238a'),
      (REG,'20465cae8f22181b64020e7740b5497a436e0ce6b32a138f659b027e4c846122'),
      (PUBLIC,'01893272f14c92f04a173702dd07d8610b847dfc90330a78c74b32590ec731a8')]:bind(p,h,pins)
    for n,h in read(BASE)['files'].items():bind(TAPE/n,h,pins)
    for n,h in read(BASE)['pins'].items():bind(Path(n),h,pins)
    check(read(PROOF)['receipt']==sha(BASE) and not read(BASE)['returns_read'],'scope')
    gaps={x['代码']:x for x in rows(TAPE/'缺口逐股.csv') if x['按报价缺口分组']=='仅末日'}
    reg={x['代码']:x for x in rows(REG.parent/'全池登记线索.csv') if x['信号日']==DAY and x['代码'] in gaps}
    snap=read(SNAP3)
    pool={x['symbol']:x for x in snap['rows'] if x['decision']=='ELIGIBLE_OBSERVED'}
    pages=read(CAPTURE)['pages']
    vendor={x['ticker']:x for x in records(Path(pages['tickers']['path'])) if x['table']=='stocks' and x['ticker'] in gaps}
    check(gaps.keys()==reg.keys()==vendor.keys() and len(gaps)==21,'held group')
    sec=originals(pins,reg)
    raw=read(PUBLIC)
    bind(PUBLIC.parent/'21只价格公开页摘数.json',raw['supersedes'],pins)
    check(clock(raw['lower'])<clock(raw['upper'])<clock(snap['meta']['clock']),'retrieval interval')
    pubs=defaultdict(dict)
    for src in raw['data']:
        t=src['t']
        k=src['source']
        url={'sa':'https://stockanalysis.com/stocks/'+t.lower()+'/history/',
             'ce':'https://chartexchange.com/symbol/nasdaq-'+t.lower()+'/historical/'}[k]
        check(url==src['url'] and t in src['page'] and k not in pubs[t] and src['latest']<=DAY,'public page')
        pts={p['d']:p for p in src['points']}
        check(len(pts)==len(src['points']) and set(pts)<={START,'2026-12-14',DAY} and
            all(F(p['c'])>0 and F(p['vol'])>=0 for p in pts.values()),'dates')
        if k=='sa':check(src['summary']['stamp']=='2026-12-15T16:00:00-05:00','header')
        pubs[t][k]=src,pts
    check(pubs.keys()==gaps.keys() and all(set(a)=={'sa','ce'} for a in pubs.values()),'paired')
    local=defaultdict(list)
    bind(LEDGER,sha(LEDGER),pins)
    with LEDGER.open() as f:
        for line in f:
            r=json.loads(line)
            if r['symbol'] in gaps and r['status']=='downloaded':local[r['symbol']].append(r['last_date'])
    check(all(d<DAY for seq in local.values() for d in seq),'check newer independent prices')
    q={d:{x['ticker']:x for x in rows(Path(pages[d]['path']))} for d in (START,DAY)}
    board=rows(TAPE/'roc10_trend.csv')
    roc={}
    for r in board:
        t=r['代码']
        if not r['名次']:continue
        roc[r['永久ID']]=100*(F(q[DAY][t]['close'])/F(q[START][t]['close'])-1)
    check(len(roc)==2492,'scored')
    edges=[]
    for sign,k in [(-1,KEYS[0]),(1,KEYS[1])]:
        ids=sorted(roc,key=lambda s:(roc[s]*sign,s))
        check(ids==[r['永久ID'] for r in rows(TAPE/(k+'.csv')) if r['名次']],'order')
        edges.append(roc[ids[19]])
    b=['代码 永久ID CIK 交易所提示 原登记线索 复核依据 申报号 SEC接收UTC SEC链接 单位代码 其他证券代码 Kibot同码末日 起点收盘 末日报送量 末日逐日报价页数 历史行核对 末日已见报价最低 末日已见报价最高 触及原前20边界 原状态'.split()]
    refs=['代码 来源 位置 日期 价格 页面成交量 页面最新历史日期 文本行号 链接'.split()]
    stats=Counter()
    for t,x in gaps.items():
        sid=x['永久ID']
        m=reg[t]
        s=pool[t]
        check(sid==m['永久ID']==s['security_id']=='SHARADAR:'+vendor[t]['permaticker'] and vendor[t]['secfilings'].endswith(m['CIK']),'identity')
        check(t not in q[DAY] and set(s['actions'])<={'relation'} and F(q[START][t]['volume'])>0,'held')
        if t in sec:
            e=sec[t]
            note='SEC封面普通股单列' if t=='JBIO' else 'SEC封面A类股与单位分列'
        else:
            check(m['四个月登记复核']=='普通股标题' and m['SEC受理UTC'][:10]<=DAY and m['申报链接'].startswith('https://www.sec.gov/'),'registration')
            e=dict(accession=m['对应申报号'],accepted=m['SEC受理UTC'],url=m['申报链接'],unit='',other='')
            note='原登记表普通股标题'
        vals=[]
        exact=[]
        for k,(src,pts) in sorted(pubs[t].items()):
            top=src.get('summary')
            if top:
                check(F(top['c'])>0,'visible header')
                refs.append([t,k,'页首显示',DAY,top['c'],'',src['latest'],top.get('source_line',70),src['url']])
                vals.append(F(top['c']))
            for d,v in sorted(pts.items()):
                refs.append([t,k,'历史行',d,v['c'],v['vol'],src['latest'],v['source_line'],src['url']])
                if d==DAY:
                    exact.append(F(v['c']))
                    vals.append(F(v['c']))
        label='仅页首参考' if not exact else '一页历史行' if len(exact)==1 else '两页价格相同' if len(set(exact))==1 else '两页价差不超过半美分' if abs(exact[0]-exact[1])<=F('0.005') else '两页差异超半美分'
        stats[label]+=1
        start=q[START][t]['close']
        # Compare cross-products only. No eligibility expansion and no synthetic ranking.
        touch=any(p*100>=F(start)*(100+edges[0]) or p*100<=F(start)*(100+edges[1]) for p in vals)
        stats['touch']+=int(touch)
        b.append([t,sid,m['CIK'],s['financial_status'],m['四个月登记复核'],note,e['accession'],e['accepted'],e['url'],e['unit'],e['other'],
                  max(local[t],default='无可复用文件'),start,x['末日报送量'],len(exact),label,float(min(vals)),float(max(vals)),int(touch),'保留供应商缺行情，未评分'])
    csvfile(td/'末日逐股.csv',b)
    csvfile(td/'页面价格线索.csv',refs)
    return dict(signal=DAY,grade='C',formal=False,returns_read=False,code=sha(CODE),pins=pins,checked=len(gaps),
        evidence=sec,stats=dict(stats),thresholds=[str(y) for y in edges],files={p.name:sha(p) for p in td.iterdir()},
        scope='按原有2492只的第20名检验已见价格，半美分只为展示精度分组。页首和历史行分开，来源不保证独立或符合官方收盘定义。不得补值、恢复评分或外发。')
if __name__=='__main__':
    guard(OUT,4<<30)
    t0=perf_counter()
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=BOARD) as tmp:
        td=Path(tmp)
        result=run(td)
        write(td/REPORT.name,result)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==result and all(sha(OUT/n)==h for n,h in result['files'].items()),'stored')
        record('03',REPORT)
        print(REPORT,sha(REPORT),result['stats'],round(perf_counter()-t0,2))
