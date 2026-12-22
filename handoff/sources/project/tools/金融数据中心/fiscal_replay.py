"""Independent checks on statement keys, SEC scope and both sides of every archived decision cutoff."""
from collections import Counter,defaultdict
from datetime import datetime
from pathlib import Path
import tempfile
import shutil
import zipfile

from center import M,V,guard,check,sha,read,external_output_lock
from evidence import save_new,commit
from governance import WORK,RULE,PLAN,SNAP
from normalize import connect
from fiscal_link import OUT as BASE, inputs, POLICY as P
from security_timeline import FILES

SCRIPT=Path(__file__)
OUT=WORK/'财报时点回放'/sha(SCRIPT)[:16]
POLICY=dict(P,目标='核对财务原包全部键与记录分类，独立找出所有候选申报跨月末截止的情况，包含从未被采用的报表。',
 输入='完整财务原包、定期报表原行、时点争议、试算原始读入记录及全部月末决策时点。',
 判断规则='按原包整行读取后独立统计主体、期间、同日申报号。按实际档案逐个检查引用列表和未被引用的候选。若两时刻分处截止两侧则单列，不按结果挑选时刻。',
 独立验收='按原 ZIP 双向重查完整主键。按每个证券每个时点直接遍历，核对已选、未选、缺值、窗口，合成边界检验包含精确截止。',
 完成条件='原键、分区和候选状态逐项对账。每个历史引用可回查，潜在漏引与提前使用均有记录。只登记阶段证据。')

def stamp(x):
    v=datetime.fromisoformat(x)
    check(v.tzinfo is not None,'unqualified timestamp')
    return v

def straddles(a,b,end):
    return min(a,b)<=end<max(a,b)

def compare(d,a,b,columns):
    for first,second in ((a,b),(b,a)):
        check(not d.execute(f'select {columns} from {first} except all select {columns} from {second} limit 1').fetchall(),'independent diff '+first)

def raw_keys(d,base,tmp):
    raw=read(SNAP)['fundamentals']
    path=Path(raw['path'])
    check(sha(path)==base['source']['sha256'] and path.stat().st_size==base['source']['bytes'],'raw digest')
    f=tmp/'source.csv'
    with zipfile.ZipFile(path) as z:
        check(z.namelist()==['fundamentals.csv'],'member')
        with z.open('fundamentals.csv') as stream,f.open('xb') as writer:
            shutil.copyfileobj(stream,writer,8<<20)
    d.execute("""create temp table extracted as select ticker,dimension,date,reportperiod from read_csv(?,
        all_varchar=true,header=true,strict_mode=true,nullstr='__NO_NULL__')""",[str(f)])
    columns=','.join(raw['pk'])
    f.unlink()
    compare(d,'extracted','result',columns)
    d.execute("""create temp table check_by_period as select m.ticker,m.security_id,m.cik,s.reportDate,
          count(distinct accessionNumber) n,count(distinct c.accession) disputes
          from master m join statements s using(cik)
          left join cases c on c.cik=s.cik and c.accession=s.accessionNumber group by 1,2,3,4""")
    d.execute("""create temp table check_by_date as select m.ticker,s.reportDate,s.filingDate,
          count(distinct s.accessionNumber) n,min(s.accessionNumber) first_acc,
          count(distinct c.accession) disputes,count(distinct s.accessionNumber) filter(where right(s.form,2)='/A') amendments
          from master m join statements s using(cik)
          left join cases c on c.cik=s.cik and c.accession=s.accessionNumber group by 1,2,3""")
    d.execute("""create temp view comparison as select x.*,m.security_id,m.cik,m.cik_size,
        p.n period_count,p.disputes disputed_period,t.n same_day,t.disputes disputed_day,t.amendments,
        if(t.n=1,t.first_acc,null) possible_id,
        case when m.cik is null then 'NO_CIK' when p.n is null then 'NO_PERIOD'
             when x.dimension in ('MRQ','MRY','MRT') then 'REVISION_UNKNOWN'
             when t.n=1 then 'ONE_DATE_CANDIDATE' when t.n>=2 then 'MULTIPLE' else 'PERIOD_ONLY' end matching
        from extracted x left join master m using(ticker)
          left join check_by_period p on p.ticker=x.ticker and x.reportperiod=p.reportDate
          left join check_by_date t on x.ticker=t.ticker and t.reportDate=x.reportperiod and t.filingDate=x.date
          and x.dimension in ('ARY','ART','ARQ')""")
    compare(d,'comparison','result',columns+',security_id,cik,cik_size,period_count,disputed_period,same_day,disputed_day,amendments,possible_id,matching')
    check(not d.execute('select 1 from result where eligible or vendor_available_at is not null limit 1').fetchone(),'unauthorized')
    years={y:n for y,n in d.execute('select left(date,4),count(*) from extracted group by 1').fetchall()}
    check(sum(years.values())==base['source']['rows'] and set(years)=={Path(k).parent.name[5:] for k in base['files']},'years')
    return years

def replay(d,stats):
    check(straddles(1,2,1) and straddles(2,1,1) and not any(straddles(*r) for r in [(1,2,0),(1,2,2),(2,2,2)]),'boundary')
    results=Counter(d.execute("""select security_id,observation_date,ord,accession,exact_dates,dependency,crosses from impact""").fetchall())
    mapping=dict(d.execute('select security_id,cik from master').fetchall())
    notices=defaultdict(list)
    for cik,acc,day,period,a,b in d.execute("""select cik,accession,filed_old,reportDate,stamp_old,stamp_new from cases""").fetchall():
        notices[cik].append((acc,day,period,stamp(a),stamp(b)))
    bydate=defaultdict(list)
    rows={}
    for idx,sid,branch,day,period,modeled in d.execute('select ordinal,security_id,dimension,date,reportperiod,modeled_utc from historical').fetchall():
        rows[idx]=(sid,branch,day,period)
        if mapping[sid] in notices:
            bydate[sid,period,day].append([idx,branch,modeled])
    check(len(rows)==stats['source_rows'] and stats['period_drift']==0,'historical keys or changed period')
    checked=Counter()
    crossings=[]
    observations=references=0
    q=d.execute("""select security_id,observation_date,cutoff_utc,annual_ordinals,quarter_ordinals,route,
        reportperiod,modeled_ratio is not null from prior order by 1,2""")
    while chunk:=q.fetchmany(4096):
        for sid,obs,cutoff,annual,quarter,route,reported,valued in chunk:
            observations+=1
            cik=mapping[sid]
            refs={}
            for kind,keys in [('ARY',annual),('ARQ',quarter)]:
                for idx in keys or []:
                    stock,dim,day,period=rows[idx]
                    check(stock==sid and kind==dim and idx not in refs,'branch')
                    refs[idx]=(dim,day,period)
                    references+=1
            if cik not in notices:
                continue
            end=stamp(cutoff)
            for acc,day,period,a,b in notices[cik]:
                split=straddles(a,b,end)
                if split:
                    candidates=sorted(bydate[sid,period,day])
                    crossings.append(dict(security=sid,cik=cik,observation=obs,cutoff=cutoff,accession=acc,filed=day,reported=period,
                        old_in=a<=end,new_in=b<=end,selected_period=reported,valued=valued,refs=candidates,
                        utilized=any(idx in refs for idx,*_ in candidates),later_model=bool(candidates) and
                        all(v and stamp(v)>end for _,_,v in candidates),eligible=False))
                for idx,(dim,filed,when) in refs.items():
                    if day!=filed and period!=when:
                        continue
                    category='NO_VALUE' if not valued else 'OTHER_BRANCH' if dim!=route else 'SAME_PERIOD' if when==reported else 'WINDOW'
                    checked[sid,obs,idx,acc,day==filed and period==when,category,split]+=1
    check(results==checked and observations==stats['prior_rows'] and references==stats['references'],'archived discrepancies')
    return crossings

def run():
    guard(OUT,9<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    base=inputs()
    src=BASE/'回查'
    record=read(src/'回读.json')
    check(read(BASE/'依据.json')==base and sha(BASE/'依据.json')==record['binding'] and
          all(sha(src/k)==v for k,v in record['files'].items()),'snapshot binding')
    cfg=save_new(OUT/'范围.json',dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,
                                  ledger=sha(src/'回读.json'),scope=record['binding']))
    with tempfile.TemporaryDirectory(dir=OUT) as path,connect() as d:
        for name,files in [('result',str(src/'快照逐键.parquet')),('statements',list(base['sec'])),('cases',str(src/'争议定位.parquet')),
               ('master',str(FILES/'master.parquet')),('impact',str(src/'原试算引用.parquet')),
               ('historical',base['fact']['path']),('prior',list(base['months']))]:
            d.read_parquet(files,hive_partitioning=False).create_view(name)
        crossings=replay(d,record['stats'])
        print('cutoffs',len(crossings),'utilized',sum(t['utilized'] for t in crossings),flush=True)
        years=raw_keys(d,base,Path(path))
    check(sha(SCRIPT)==read(OUT/'范围.json')['program'],'script drift')
    receipt=OUT/'财报时点回查.json'
    states={j:'PARTIAL' for j in base['tasks']}
    digest=save_new(receipt,dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),scope=cfg,
       states=states,years=years,raw_difference=0,reference_difference=0,crossings=crossings,eligible=False,
       limits=['仅登记财报时间、候选关联、定期报表缺口与归档引用回查。','缺报期与同日多报需追查。MR 缺版本，全部缺供应商可靠时点。']))
    commit({k:(s,receipt) for k,s in states.items()})
    print(receipt,digest,len(states),sum(years.values()))

if __name__=='__main__':
    with external_output_lock(M/'财报时点回放.lock'):
        run()
