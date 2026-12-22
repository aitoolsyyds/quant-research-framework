"""Primary endpoint leads, for signal audits only. Never infer execution or returns."""
import argparse
from collections import Counter,defaultdict
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,guard,check,external_output_lock,sha,write,read
from trial_v32 import bind,task_check,csvfile,record
from verify_trial_v32 import rows
from volume_venue_v321 import EVENTS,FILES
from verify_volume_venue_v321 import read_day,OUT as EARLY,REPORT as PRIOR
from fetch_volume_venue_v321 import BINDING,OUT as LATEST,REPORT as ADDED
from event_history import tape
from event_tape import ROOT
from normalize import connect

CODE=Path(__file__).resolve()
OUT=LATEST/('前20关联-'+sha(CODE)[:12])
REPORT=OUT/'逐信号复验.json'


def catalog(db,pins):
    bind(EVENTS,'47c6eb4e270f94dada2820b9408b4e2668d7e201c143df73f45012786b1c29bc',pins)
    index=FILES/'区间.json'
    bind(index,'7dce17909be5b07293b6ab1766b9ba027c1f7146ddb389e99cc800a9665f7bde',pins)
    db.read_parquet(bind(FILES/'periods.parquet',read(index)['files']['periods.parquet'],pins)).create_view('periods')
    db.read_parquet(str(EVENTS)).create_view('v')
    q=db.execute
    q("""create temp table leads as select sid,ticker_hint,d::varchar d,freq,signal_day,side0,p1,p2,p3 from v
        where horizon=1 and reason='IN_PERIOD' and least(p1,p2,p3)<=20""")
    check(q("""select count(*),count(distinct(sid,d)),count(distinct d),count(distinct(sid,freq,signal_day)),
             countif(freq='long'),count(distinct sid) from leads""").fetchone()==(384,338,310,293,5,85),'primary keys')
    windows=defaultdict(list)
    for s,t,d,sym,venue,start,end in q("""select sid,ticker_hint,d,symbol_hint,exchange_hint,valid_from,valid_to
        from (select distinct sid,ticker_hint,d from leads) join periods on security_id='SHARADAR:'||sid::varchar
        and ticker=ticker_hint and d between valid_from and valid_to order by sid,d,valid_from,valid_to,symbol_hint""").fetchall():
        windows[s,d].append((sym,venue or '未知',start,end))
    check(len(windows)==338 and Counter(map(len,windows.values()))=={1:326,2:12},'venue intervals')
    return windows,q('select * from leads order by signal_day,freq,sid,d,side0').fetchall()


def pages(windows,pins):
    bind(PRIOR,BINDING,pins)
    bind(ADDED,sha(ADDED),pins)
    baseline,added=read(PRIOR),read(ADDED)
    check(added['source']==BINDING and not added['returns_read'] and len(added['sources'])==212,'scope')
    def load(report,name):
        p=report.parent/name
        bind(p,read(report)['files'][name],pins)
        return {(int(r['永久编号']),r['日期']):r for r in rows(p)}
    early=load(PRIOR,'前20报送核对.csv')
    extra=load(ADDED,'新增逐行依据.csv')
    check(set(early)==set(windows) and len(extra)==237 and set(extra)=={k for k,r in early.items() if r['核查范围']=='未取'},'slots')
    queue=defaultdict(list)
    for key,r in early.items():
        s,day=key
        t=r['主档代码线索']
        for feed in extra.get(key,r)['范围' if key in extra else '核查范围'].split(','):
            queue[day,feed].append((s,t,'主档代码'))
        for sym,venue,lo,hi in windows[key]:
            if venue=='OTC':
                entry=(s,sym,'主档代码' if sym==t else '区间异码')
                if entry not in queue[day,'FORF']:queue[day,'FORF'].append(entry)
    check(sum(k=='FORF' for d,k in queue if any(any(u[1]=='OTC' for u in windows[s,d]) for s,*_ in queue[d,k]))==14,'OTC')
    return early,extra,queue,{**baseline['sources'],**added['sources']}


def verify(queue,expected,limit):
    budget=[limit]
    pages={}
    alerts=defaultdict(list)
    results=['永久编号 日期 查找代码 依据 设施 文件 行号 报送量 市场'.split()]
    for (d,k),items in sorted(queue.items()):
        path=ROOT/(k+'shvol'+d.replace('-','')+'.txt')
        if not path.exists():
            check(k=='FORF' and path.name not in expected,'missing verified file')
            if not budget[0]:continue
            tape(d,k,budget)
        ref,hits=read_day(path,[i[1] for i in items])
        if path.name in expected:check(ref==expected[path.name],'source edit')
        pages[path.name]=ref
        for s,t,role in sorted(items):
            n,vol,venue=hits.get(t,['','',''])
            results.append([s,d,t,role,k,path.name,n,vol,venue])
            alerts[s,d].append((role,k,n,vol,venue))
    print('pages',len(pages),len(queue),'new',limit-budget[0],flush=True)
    return pages,alerts,results


def assemble(early,extra,windows,signals,alerts):
    data=['永久编号 日期 主档代码 Kibot线索 主档同码正量设施 区间异码正量设施 交易所与历史代码线索 区间条数 前20引用'.split()]
    coverage=Counter()
    flags={}
    for key,r in sorted(early.items()):
        matches=alerts[key]
        def positive(i):return i[2] and Decimal(i[3])>0
        listing=sorted(x[1] for x in matches if positive(x) and x[0]=='主档代码')
        other=sorted(x[1] for x in matches if positive(x) and x[0]!='主档代码')
        category=('上市及场外' if 'FORF' in listing and len(listing)>1 else '场外' if 'FORF' in listing else
                  '上市设施' if listing else '未见主档同码正量')
        coverage[category]+=1
        old=extra.get(key,r)
        checked=old['范围'] if key in extra else old['核查范围']
        check(bool(set(checked.split(','))&set(listing))==(old['监管同码状态']=='同码正量'),'previous')
        if key in extra:
            item,=[m for m in matches if m[1]==checked]
            check(list(map(str,item[2:]))==[old['行号'],old['报送量'],old['设施']],'row reversal')
        flags[key]=[category,','.join(listing),','.join(other),len(windows[key])]
        data.append([key[0],key[1],r['主档代码线索'],r['Kibot状态'],*flags[key][1:3],
                     ' | '.join(' '.join(z) for z in windows[key]),len(windows[key]),r['前20引用次数']])
    check(Counter((s,d) for s,t,d,*_ in signals)=={k:int(r['前20引用次数']) for k,r in early.items()},'reconcile')
    links=['永久编号 主档代码 端点日 频率 信号日 方向 同池动量或追涨 同池毛利或反转 同池等权 报送线索 同码设施 异码设施 区间条数'.split()]
    for s,t,d,*rest in signals:
        check(early[s,d]['主档代码线索']==t,'ticker')
        links.append([s,t,d,*rest,*flags[s,d]])
    return data,links,dict(coverage)


def run(limit):
    guard(OUT,3<<30)
    guard(ROOT,3<<30)
    task_check()
    pins={}
    with connect() as db:windows,signals=catalog(db,pins)
    early,extra,queue,expected=pages(windows,pins)
    inventory,alerts,results=verify(queue,expected,limit)
    if len(queue)!=len(inventory):return
    data,links,coverage=assemble(early,extra,windows,signals,alerts)
    with TemporaryDirectory(dir=LATEST) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        for name,table in [('逐设施.csv',results),('主期限前20证券日.csv',data),('逐信号关联.csv',links)]:
            csvfile(tmp/name,table)
            check(len(rows(tmp/name))==len(table)-1,'row count')
        proof=dict(code=sha(CODE),pins=pins,sources=inventory,days=coverage,alternate_hits=sum(bool(r[5]) for r in data[1:]),
                   files={p.name:sha(p) for p in sorted(tmp.iterdir())},returns_read=False,grade='C',formal=False,
                   scope='固定区间内主期限，同池各榜前20关联零量端点。不同交易设施不相加。历史区间交界两侧都查，未见报送不推断无成交。身份、交易资格、成交价与终值另核。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==v for k,v in proof['files'].items()),'readback')
        with external_output_lock(M/'V3.2.lock'):record('04',REPORT)
        print(REPORT,sha(REPORT),coverage,proof['alternate_hits'])


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0,choices=range(13))
    with external_output_lock(M/'V3.2监管成交量.lock'):
        run(p.parse_args().fetch_limit)
