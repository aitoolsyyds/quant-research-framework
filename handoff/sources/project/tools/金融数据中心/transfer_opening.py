"""Venue transfers and Nasdaq additions use separate denominators. No inferred listing entitlement."""
import csv
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
from datetime import datetime
from center import M,V,guard,sha,read,check,external_output_lock
from governance import RULE,PLAN,WORK
from evidence import save_new
from nasdaq_cross import prepare,candidates,SCOPE,STATUS,INDEP
from security_timeline import FILES
from event_history_check import load_index,bit_dates,OUT as GAPS
from normalize import connect
from kibot_reference import inventory,LEDGER,BRANCH,flags
from opening_archives import POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'转板与新增证券首日'/sha(SCRIPT)[:16]
FIRST='2018-08-01'
POLICY=dict(BASE,目标='用全部转场事件和全部 Nasdaq 实际新增记录分两路找首日缺口，避免只在已有价格之间查缺行。',
    范围='冻结快照全部交易场所变更、全部证券类型。交易所独立记录覆盖已取得四个完整窗口。监管报送的合并文件从 2018 年 8 月起单独取证。',
    输入='原始日期位图、主档及交易代码变更、Nasdaq 实际新增原表、证券区间、Kibot 未复权原件。',
    输出='转出转入配对、起点早于报价的每个日历位置、全部新增记录位置和行情键、外部对照与待查报送。',
    判断规则='同一代码和日期的转出与转入均须有对应原件。参考交易日只定位。登记代码、区间候选和异名代码不互相代替，先向后续同号行动追索再列候选。实际新增单独计数，排除预告。',
    核验依据='已检查交易所分页与原始包摘要、报价位图、逐份行情记录、监管报送。按来源、代码、日期精确查找。',
    异常分类='同码无身份、异码有区间线索、未见报价、转场早于报价、交易所日期不同、交易代码和复权口径未决。',
    修复方法='按来源逐键回放上市日、代码与市场迁移。用历史监管报送和外部日线复核缺口，不据此填价或决定资格。',
    关联影响='Q03、Q04、Q05、Q06、Q08、Q09、Q14、Q15、Q19、Q20、Q21、Q22。',
    独立验收='原始公司行动 ZIP、原始主档及版本回放、列式查询和交易所日表反查。覆盖转板首日、跨日缺口和预告反例。',
    完成条件='各分母、证据空白和冲突可重查。逐证券独立身份、口径和授权通过才可使用。')
def first(v,days):
    return days[(v&-v).bit_length()-1] if v else None
def independent(wanted):
    refs=inventory()['raw']
    results={}
    for t,scope in sorted(wanted.items()):
        if t not in refs:continue
        file=BRANCH/'raw/kibot/raw'/(t+'.csv')
        check(sha(file)==refs[t]['sha256'],'异源文件 '+t)
        values={}
        with file.open(newline='') as f:
            for n,r in enumerate(csv.reader(f,strict=True),1):
                day=r[0][6:]+'-'+r[0][:2]+'-'+r[0][3:5]
                if day not in scope:continue
                check(day==datetime.strptime(r[0],'%m/%d/%Y').date().isoformat() and day not in values,'日线')
                values[day]=[n,r[1:],flags(*map(Decimal,r[1:]))]
        results[t]=dict(source=refs[t],file=str(file),values=values)
    return results
def classify(direct,linked,ids):
    if direct:return 'SAME_KEY_WITH_HINT' if ids else 'SAME_KEY_NO_INTERVAL'
    return 'OTHER_KEY_WITH_HINT' if linked else 'NO_OBSERVATION'
def run():
    guard(OUT,4<<30)
    masks,days,ref=load_index()
    idx={d:i for i,d in enumerate(days)}
    def hits(t,d):
        return [a for a in ('stocks','funds','daily') if int(masks[a].get(t,'0'),16)>>idx[d]&1]
    _,hints,_,conf=prepare()
    files=read(FILES/'区间.json')['files']
    check(sha(FILES/'roles.parquet')==files['roles.parquet'],'主档')
    symbol=defaultdict(set)
    changes=defaultdict(list)
    registry={}
    movement=defaultdict(dict)
    with connect() as db:
        for sid,t in db.execute('select security_id,ticker from read_parquet(?)',[str(FILES/'periods.parquet')]).fetchall():symbol[sid].add(t)
        for t,sid,dt,cik,cat,name,ids in db.execute("""select ticker,security_id,firstpricedate,cik,category,name,cusips from read_parquet(?) where "table"='stocks'""",[str(FILES/'roles.parquet')]).fetchall():
            registry[t]=dict(sid=sid,first=dt,cik=cik,category=cat,name=name,cusips=ids)
        for d,t,a,b,c,sec,phase,name in db.execute("""select date,ticker,action,contraticker,contraname,security_id,phase,name
            from read_parquet(?) where action in ('exchangefrom','exchangeto','tickerchangefrom','tickerchangeto','listed','split') order by all""",[str(FILES/'edges.parquet')]).fetchall():
            if a.startswith('exchange'):
                check(a not in movement[d,t] and b=='N/A','转场原件')
                movement[d,t][a]=[c,sec,phase,name]
            else:changes[sec].append([d,a,b])
    wanted=defaultdict(set)
    sources={}
    adds=[]
    byname=defaultdict(list)
    for lo,hi in SCOPE:
        path=STATUS/(lo+'.json')
        proof=INDEP/path.name
        check(sha(path)==read(proof)['window'] and read(proof)['script']==sha(SCRIPT.with_name('nasdaq_status_check.py')),'交易所窗口')
        sources[lo]=[sha(path),sha(proof)]
        for i,j,d,t,n,event,*other in read(path)['records']:
            if event!='Security Additions':continue
            check(lo<=d<=hi and d in idx,'新增日期')
            byname[t].append(d)
            ids=candidates(hints,t,d)
            direct=hits(t,d)
            alias={s:hits(s,d) for sid in ids for s in sorted(symbol[sid]) if s!=t}
            status=classify(set(direct)-{'daily'},any(set(v)-{'daily'} for v in alias.values()),ids)
            adds.append(dict(source=[lo,i,j],date=d,ticker=t,name=n,candidates=ids,observed=direct,alternatives=alias,status=status,eligible=False))
            if status!='SAME_KEY_WITH_HINT':wanted[t].add(d)
    pairs=[];early=[];scope=defaultdict(set)
    for (d,t),row in sorted(movement.items()):
        origin,sec,phase,name=row['exchangefrom']
        dest,sid,stage,title=row['exchangeto']
        check(sec==sid and phase==stage,'场所双向')
        pairs.append([d,t,sid,origin,dest,stage])
        if stage!='BEFORE_START':continue
        a=registry[t]
        lo=first(int(masks['stocks'][t],16),days)
        check(a['sid']==sid and a['first']==lo and d<lo and d in idx,'起点冲突 '+t)
        span=days[idx[d]:idx[lo]]
        listed=[b for dt,k,b in changes[sid] if k=='listed' and dt==lo]
        alt=sorted({t,*listed,*(b for dt,k,b in changes[sid] if k.startswith('tickerchange') and d<=dt<=lo)}-{'','N/A'})
        dates={s:sorted(z for z in byname[s] if d<=z<=lo) for s in alt}
        for s in alt:wanted[s].update(span+[lo])
        lead={s:{day:hits(s,day) for day in span if hits(s,day)} for s in alt}
        if dest!='OTC':
            for day in span:
                if day>=FIRST:scope[day].update(alt)
        early.append(dict(ticker=t,date=d,identity=a,origin=origin,destination=dest,transition=name,listed=listed,
            aliases=alt,dates=dates,sessions=span,other_keys=lead,actions=changes[sid],eligible=False))
    check(len(adds)==len({tuple(z['source']) for z in adds}) and all(len(z)==2 for z in movement.values()),'分母')
    check(classify([],True,['a'])=='OTHER_KEY_WITH_HINT' and classify(['stocks'],False,[])=='SAME_KEY_NO_INTERVAL','反例')
    assets=independent(wanted)
    observed=[r for y in ('2024','2025') for r in read(GAPS/y/'应有行待核.json')]
    for r in observed:
        t,d=r['ticker'],r['date']
        check(any(z['ticker']==t and z['date']==d and d in z['dates'][t] for z in early) and assets[t]['values'][d][2]&23==0,'历史样例')
    check(any(r['ticker']=='SSII' and r['identity']['first'] in r['dates']['SSII'] and r['date'] not in r['dates']['SSII'] for r in early),'同日反例')
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,calendar=ref,exchanges=sources,
        master=files['roles.parquet'],timeline=conf,ledger=sha(LEDGER),earliest_cnms=FIRST,
        sources={y:sha(GAPS/y/'应有行待核.json') for y in ('2024','2025')})
    binding=save_new(OUT/'范围.json',cfg)
    data={'转板配对':pairs,'实际新增':adds,'转板领先':early,'独立行情':assets,'报送查找':{d:sorted(v) for d,v in scope.items()}}
    saved={k:save_new(OUT/(k+'.json'),v) for k,v in data.items()}
    stats=dict(pairs=len(pairs),stages=dict(Counter(z[-1] for z in pairs)),early=len(early),issuances=len({r['identity']['sid'] for r in early}),
        positions=sum(len(z['sessions']) for z in early),transfers=dict(Counter(z['destination'] for z in early)),nms=len(scope),
        additions=len(adds),classes=dict(Counter(z['status'] for z in adds)))
    path=OUT/'转板核验.json'
    print(path,save_new(path,dict(binding=binding,refs=saved,stats=stats,eligible=False)),stats,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'转板首日.lock'):run()
