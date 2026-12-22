"""04. Retrospective, same-symbol volume evidence only. No substitution, weights or returns."""
from collections import Counter,defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
from decimal import Decimal
from html import escape
import csv,re
from center import M,sha,read,check,guard,write,external_output_lock
from trial_v32 import task_check,record,csvfile
from normalize import connect
from event_history import tape
from event_tape import ROOT,HEAD
from verify_volume_v321 import OUT as PRIOR,REPORT as INPUT,a
from verify_comparison_scope_v321 import OUT as WINDOWS
from terminal_traces_v32 import FILES
from terminal_docs_v32 import RAW,verify_doc
from filing_history import clean
from settlement_index_check import PACKAGE,filings

CODE=Path(__file__).resolve()
OUT=PRIOR/('监管报送-'+sha(CODE)[:12])
REPORT=OUT/'监管与交易场所.json'
DOCUMENTS=[
    "1521036/000119312516490104/d117052d10k.htm",
    "1521036/000119312517053986/d269039d10k.htm",
    "73290/000151316216000987/form10k.htm",
    "1070081/000107008117000062/ptct1231201610-k.htm",
    "1698514/000149315223013794/ex99-1.htm",
    "1354457/000135445723000477/nesrdelistreason.txt",
    "1070081/000107008117000121/a8-k92817.htm"
]
CIKS={'LNTH':'0001521036','BMRA':'0000073290','PTCT':'0001070081','NESR':'0001698514'}
CHANNELS={'FORF':'O','FNSQ':'Q','FNYX':'N','CNMS':'BQND'}
EVENTS=WINDOWS/'零量端点引用.parquet'
DAYS=PRIOR/'同码有量待核.csv'


def evidence(pins):
    a.pin(pins,PACKAGE,'6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31')
    checks=['NASDAQ under the symbol “LNTH”','NASDAQ Global Market under the symbol “LNTH”',
       'common stock started trading on Nasdaq on August 26, 2016','Global Select Market under the symbol “PTCT”',
       'suspended on Nasdaq at the open of the market on Friday, April 28, 2023',
       'securities would be suspended on April 28, 2023','Peripheral and Central Nervous Systems']
    facts=[]
    with ZipFile(PACKAGE) as z:
        for rel,token,t in zip(DOCUMENTS,checks,['LNTH','LNTH','BMRA','PTCT','NESR','NESR','PTCT'],strict=True):
            folder,accession,doc=rel.split('/')
            info=verify_doc(rel)
            f=RAW/rel
            text=clean(f.read_bytes().decode('utf8','replace'))
            check(token in text and (int(folder)==int(CIKS[t]) or doc=='nesrdelistreason.txt'),'document')
            if doc=='nesrdelistreason.txt':
                check('July 20, 2023' in text and 'National Energy Services Reunited Corp.' in text,'delisting')
            if doc=='ex99-1.htm':check('“NESR”' in text and 'Expert Market' in text,'OTC')
            entry,=[r for r in filings(z,CIKS[t],('10-K','6-K','8-K','25-NSE')) if r[0].replace('-','')==accession]
            check(entry[6]==doc or (doc,entry[1]) in [('nesrdelistreason.txt','25-NSE'),('ex99-1.htm','6-K')],'type')
            facts.append([t,CIKS[t],entry[1],entry[0],entry[5],info['at'],doc,
                          'https://www.sec.gov/Archives/edgar/data/'+rel,info['sha256']])
            pins[str(f)]=info['sha256']
            pins[str(f.with_suffix(f.suffix+'.json'))]=info['receipt']
    return facts


def mapping(db,pins):
    a.pin(pins,INPUT,'92469ac93a30263ee769d433014841c00eede66f3c4af4fd38fdecc8be83892f')
    a.pin(pins,DAYS,read(INPUT)['files'][DAYS.name])
    a.pin(pins,EVENTS,'47c6eb4e270f94dada2820b9408b4e2668d7e201c143df73f45012786b1c29bc')
    src=FILES/'区间.json'
    a.pin(pins,src,'7dce17909be5b07293b6ab1766b9ba027c1f7146ddb389e99cc800a9665f7bde')
    for p,alias in [(a.TICK,'symbols'),(a.EVENTS,'actions')]:
        a.pin(pins,p,a.PINS[p])
        db.read_parquet([a.pin(pins,k,v) for k,v in read(p)['files'].items()]).create_view(alias)
    p=FILES/'periods.parquet'
    db.read_parquet(a.pin(pins,p,read(src)['files'][p.name])).create_view('intervals')
    db.read_parquet(str(EVENTS)).create_view('all_refs')
    db.read_csv(str(DAYS),header=True,all_varchar=True).create_view('csv0')
    q=db.execute
    q("""create temp table items as select 永久编号::int sid,主档代码线索 ticker,端点日 d,涉及前20次数::int leaders,
       原包行 origline,同码核对 cmp0 from csv0""")
    master=q("""select sid,ticker,d,leaders,origline,cmp0,split_part(secfilings,'CIK=',2),name
            from items join symbols using(ticker) where "table"='stocks' and permaticker::int=sid
            order by leaders desc,ticker,d""").fetchall()
    check(len(master)==len({(r[0],r[2]) for r in master})==83,'mapping')
    roads=defaultdict(list)
    for sid,d,t,v,lo,hi in q("""select sid,d,symbol_hint,exchange_hint,valid_from,valid_to
            from items join intervals using(ticker) where security_id='SHARADAR:'||sid::varchar
            and d between valid_from and valid_to order by sid,d,valid_from""").fetchall():
        roads[sid,d].append((t,v or '未知',lo,hi))
    traces=q("""select r.sid,i.ticker,i.d,signal_day,freq,side0,p1,p2,p3 from all_refs r join items i
         on r.sid=i.sid and r.d::varchar=i.d where horizon=1 and reason='IN_PERIOD' and least(p1,p2,p3)<=20
         order by signal_day,freq,r.sid,i.d,side0""").fetchall()
    check(Counter((r[0],r[2]) for r in traces)=={(s,d):n for s,t,d,n,*_ in master if n},'top keys')
    check(set(r[1] for r in traces)==CIKS.keys(),'priority')
    check(q("""select action,contraname from actions where date='2023-04-28'
            and ticker='NESR' and action in ('exchangefrom','exchangeto') order by action""").fetchall()==
            [('exchangefrom','NASDAQ'),('exchangeto','OTC')],'NESR')
    return master,roads,traces


def reports(master):
    queue=defaultdict(list)
    seen={}
    proofs={}
    def scan(day,feed,symbols):
        source,values=tape(day,feed,[0])
        file=Path(source['source']['path'])
        proofs[file.name]=source
        raw=file.read_text(encoding='ascii').splitlines()
        check(raw[0].split('|')==HEAD and int(raw[-1])==len(raw)-2,'FINRA')
        targets=set(symbols)
        matches={}
        for i,b in enumerate(raw[1:-1],2):
            t=b.split('|',2)[1]
            if t in targets:
                cells=b.split('|')
                check(t not in matches and cells[0]==day.replace('-','') and
                      set(cells[5].split(','))<=set(CHANNELS[feed]),'day or facility')
                check(Decimal(cells[4])>=Decimal(cells[2])>=Decimal(cells[3])>=0,'volume')
                matches[t]=(i,cells)
        for t in targets:
            r=values.get(t)
            check(matches.get(t)==((r['line'],r['raw']) if r else None),'original row')
            seen[day,t,feed]=[file.name,r['line'] if r else '',r['raw'][4] if r else '',r['raw'][5] if r else '',source['source']['at']]
    for s,t,d,*_ in master:
        queue[d,'FNSQ' if d<'2018-08-01' else 'CNMS'].append(t)
        if t in ('NESR','SIGA'):queue[d,'FORF'].append(t)
    for (d,k),ts in sorted(queue.items()):
        scan(d,k,ts)
        other=[t for t in ts if not seen[d,t,k][1]]
        if k=='FNSQ' and other:scan(d,'FNYX',other)
    return proofs,seen


def run():
    task_check()
    guard(OUT,3<<30)
    pins={}
    facts=evidence(pins)
    with connect() as db:master,roads,traces=mapping(db,pins)
    proofs,seen=reports(master)
    data=[]
    details=[]
    for sid,t,d,n,line,cmp0,ci,name in master:
        path=roads[sid,d]
        check(path and (not n or ci==CIKS[t]),'identity evidence')
        feeds=[(k,seen[d,t,k]) for k in CHANNELS if (d,t,k) in seen]
        pos=[k for k,v in feeds if v[2] and Decimal(v[2])>0]
        for k,v in feeds:details.append([sid,t,d,k,*v,proofs[v[0]]['source']['url']])
        route=' | '.join(sym+' '+venue+' '+lo+' 至 '+hi for sym,venue,lo,hi in path)
        same=len(path)==1 and path[0][0]==t
        if t=='NESR':
            check(d in ('2023-04-28','2023-05-01') and pos==['FORF'],'NESR venue')
            note='Nasdaq 已暂停，场外有同码报送，不能假定可在 Nasdaq 开盘成交'
        elif not same:note='历史代码或转场边界须另核'
        elif pos:note='存在同码正量报送，查主源及成交口径'
        else:note='查当日交易状态，所查报送无同码正量不能证明停牌'
        data.append([sid,t,d,n,ci,name,line,cmp0,route,','.join(pos) or '未见',note])
    check(len(proofs)==92 and len([r for r in data if r[3]])==11,'scope')
    with TemporaryDirectory(dir=PRIOR) as td:
        tmp=Path(td)/'result'
        tmp.mkdir()
        for name,header,lines in [
          ('差异分流','永久编号 代码 端点日 涉及前20次数 主档CIK 主档名称 D003原行 参照量状态 历史代码和场所线索 正量报送 判读',data),
          ('监管原行','永久编号 代码 端点日 设施 文件 行号 报送总量 市场 原件收件UTC 来源',details),
          ('申报依据','代码 CIK 表单 申报号 SEC受理UTC 原件收件UTC 文件 链接 摘要',facts),
          ('前20影响','永久编号 代码 端点日 信号日 频率 侧别 动量或追涨名次 毛利或反转名次 等权名次',traces)]:
            csvfile(tmp/(name+'.csv'),[header.split()]+lines)
        overall=Counter(r[-2] for r in data)
        priority=Counter(r[-2] for r in data if r[3])
        proof=dict(code=sha(CODE),inputs=pins,finra=proofs,primary=dict(priority),total=dict(overall),
            seat_endpoints=len(traces),distinct_signals=len({(r[0],r[3],r[4]) for r in traces}),
            grade='C',returns_read=False,formal=False,authority_to_open=False,
            scope='限同码线索。历史区间两端均留候选，不用于资格推定。报送为正常时段子集，不能替代全日成交量。申报事后取得，不改信号、权重、价格或历史时点。',
            files={p.name:sha(p) for p in sorted(tmp.iterdir())})
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==h for k,h in proof['files'].items()),'receipt')
        record('04',REPORT)
        print(REPORT,sha(REPORT),overall,priority,len(traces),proof['distinct_signals'])


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()
