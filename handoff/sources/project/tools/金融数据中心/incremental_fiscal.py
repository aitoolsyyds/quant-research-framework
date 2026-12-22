"""V2.2 GP input deltas. Reopen candidate branches without running ratios or releasing inputs."""
from pathlib import Path
from collections import Counter,defaultdict
from datetime import datetime
from center import M,V,read,sha,guard,check,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from incremental_inputs import VERSION,MANUAL,GP,FINAL_REPORT,OUT as PRICE,POLICY as BASE
from incremental_check import RESULT as CHECK
from version_input_risk import scope
from merger_lineage_check import REPORT as MERGE
from version_alias_impact import REPORT as ALIAS,IMPACT
from filing_time import OUT as EVENTS
from asof_evidence import load_events
SCRIPT=Path(__file__)
OUT=WORK/'V2.2增量复验'/sha(SCRIPT)[:16]
RESULT=OUT/'财报候选.json'
QUEUE_GP=OUT/'毛利资产复验.json'
POLICY=dict(BASE,目标='反查旧试算未引用的新增、退出和变化财报。区分缺引用和缺原件。',
 范围='132个月旧月末资格和两个既有版本的直接原报年季维度。其他维度、币种证据及主档新增资格独立核验。',
 输入='原资格、旧投影、新财报37分区、证券主档、原始版本差异、合并主体与SEC申报时序。',
 输出='新旧候选、原始行和月末关系、旧队列并集。64表示新增候选，128表示变动或退出触及历史候选范围。',
 判断规则='旧模型以日期之后的首个交易收盘可见。按报告期距观察月4至32个月保守覆盖候选和备选，不把候选等同实际被选。',
 业务边界='同一编号仅供定位。供应商更新日期不等于到达时间。合并前后及仅有接收时间的资料不得因命中获得资格。',
 独立验收='Python按月反查与SQL按财报展开双向一致。逐项核对旧差异、原包配对、证券更名及时间边界。',
 完成条件='全分母与候选键守恒、月末反查一致、异常留存。仅覆盖本次版本间候选，不能授予研究资格。')
KEY='security_id,dimension,date,reportperiod'
def bindings():
    meta,base=scope()
    docs={FINAL_REPORT:'f67068149df908476891c808e7da394eaaa57df2aa5307a3d23d294b83906a44',
        CHECK:'56ed91151e53310027ea476ee11048d3f031beee6b9a559f0cb11504552db4c6',
        ALIAS:'666c83d0e6d7dda42db4370677ad2f399d7f322df378a661057abb43268f67d6',
        MERGE:'77fe2c06e70b3ab05729e9c1563d1c92a93ef37847b38d510f7b6e819da2ddb8',
        EVENTS/'全量时序.json':'04e690e131727c70827fb62fb7fd36d1100b7fed836f92e19f03ee36d6b49e39',
        MANUAL:VERSION,M/MANUAL.name:VERSION}
    check(all(sha(p)==h for p,h in docs.items()) and read(CHECK)['source']==sha(FINAL_REPORT)
        and read(ALIAS)['source']==sha(IMPACT)=='c69c2ca70d2967c095b2200ea4e8dc9bfea562e7d35005e7308490bd280d65b7','旧版证据')
    check(all(sha(Path(p))==h for p,h in read(MERGE)['sources'].items()),'合并原证据')
    paths=[]
    for y,h in read(FINAL_REPORT)['parts'].items():
        r=PRICE/y/'回执.json';p=r.parent/'复验.parquet'
        check(sha(r)==h and read(r)['file']==sha(p),'已验输入')
        paths.append(str(p))
    return meta,paths,{**base['inputs'],**{str(p):h for p,h in docs.items()},str(IMPACT):sha(IMPACT)}

def expand(db,meta,paths):
    q=db.execute
    q('create temp table obs as select security_id,observation_date d,cutoff_utc from read_parquet(?)',[meta['months']])
    q("""create temp table previous as select 'SHARADAR:'||id security_id,d,cutoff_utc,mask from read_parquet(?) where purpose='GP_AT'""",[paths])
    q('create temp table old as select * from read_parquet(?)',[meta['old']])
    q("""create temp table names as select ticker,'SHARADAR:'||permaticker security_id from read_parquet(?,hive_partitioning=false)
         where "table"='fundamentals'""",[meta['current']['tickers']])
    check(q('select count(*),count(distinct ticker),count(distinct security_id) from names').fetchone()==(17932,)*3,'主档冲突')
    q("""create temp table cur as select security_id,ticker,dimension,date,reportperiod,calendardate,fiscalperiod,gp,assets,revenue,cor,lastupdated
        from read_parquet(?,hive_partitioning=false) left join names using(ticker) where dimension in ('ARY','ARQ')""",[meta['current']['fundamentals']])
    for t,n in [('old',327788),('cur',875356)]:
        check(q(f"""select count(*),count(distinct ({KEY})),countif(security_id is null or try_cast(date as date) is null
           or try_cast(reportperiod as date) is null) from {t}""").fetchone()==(n,n,0),'应分开核对的无主档、空日期或并列')
    check(q('select count(*),count(distinct(security_id,d)),count(distinct d) from obs').fetchone()==(346942,346942,132),'月末范围')
    q('create temp table wanted as select * from cur semi join obs using(security_id)')
    q(f"""create temp table delta as select {KEY},o.ticker original,n.ticker latest,o.ordinal,n.lastupdated,
       case when o.ticker is null then 'ADD' when n.ticker is null then 'DROP' else 'CHANGE' end kind
       from old o full join wanted n using({KEY})
       where (o.ticker,o.calendardate,o.fiscalperiod,o.gp,o.assets,o.revenue,o.cor)
       is distinct from (n.ticker,n.calendardate,n.fiscalperiod,n.gp,n.assets,n.revenue,n.cor)""")
    q("""create temp table hits as select security_id,dimension,date,reportperiod,d,cutoff_utc,
      if(kind='ADD',64,128) flag from delta join obs using(security_id)
      where date<d and date_diff('month',reportperiod::date,d::date) between 4 and 32""")
    q("""create temp table combined as with triggers as (select security_id,d,bit_or(flag) extra from hits group by all)
      select security_id,d,cutoff_utc,coalesce(mask,0) prior_mask,coalesce(extra,0) extra_mask,
      coalesce(mask,0)|coalesce(extra,0) mask from obs left join previous using(security_id,d,cutoff_utc)
      left join triggers using(security_id,d)""")
    check(q('select count(*),countif(prior_mask<>0) from combined').fetchone()==(346942,585),'旧队列')
    return q

def audit(q):
    changes=q('select * from delta order by 1,2,3,4').fetchall()
    keys=defaultdict(list)
    for r in changes:keys[r[0]].append(r)
    expected={(r['security_id'],r['dimension'],r['date'],r['reportperiod'],r['ordinal']) for r in read(GP/'差异逐键.json')}
    check({(*r[:4],r[6]) for r in changes if r[-1]!='ADD'}==expected,'变动及缺失')
    counts=Counter(r[-1] for r in changes)
    check(counts=={'ADD':194,'DROP':2,'CHANGE':475},'变动分母')
    def month(d):return int(d[:4])*12+int(d[5:7])
    manual=set()
    for sid,d,cut in q('select * from obs order by 1,2').fetchall():
        check(d==cut[:10],'月末日期')
        for r in keys.get(sid,()):
            if r[2]<cut[:10] and month(r[3])+4<=month(d)<=month(r[3])+32:
                manual.add((*r[:4],d,cut,64 if r[-1]=='ADD' else 128))
    actual=q('select * from hits order by 1,2,3,4,5').fetchall()
    check(len(manual)==len(actual) and manual==set(actual),'反向比对')
    add={(sid,d) for sid,_,_,_,d,_,flag in manual if flag==64}
    check(add==set(map(tuple,read(ALIAS)['observed']['HELD_PRE_MERGER'])),'原件沿革')
    return changes,counts,actual

def in_time(cut,received,public,vendor):
    times=[datetime.fromisoformat(t) if t else None for t in (received,public,vendor,cut)]
    check(all(t is None or t.tzinfo is not None for t in times) and times[3] is not None,'时区')
    if any(t and t>times[3] for t in times[:3]):return 'LATE'
    return 'UNKNOWN' if None in times else 'ON_TIME_ONLY'

def clock(db,hits):
    load_events(db)
    q=db.execute
    info={tuple(x['key']):x for x in read(MERGE)['lines']}
    alerts=read(ALIAS)['alerts']
    ids={x['id']:x['cik'] for x in read(IMPACT)['new_candidates']}
    candidates={('SHARADAR:'+v['number']):k for k,v in alerts.items()}
    pairs={}
    for sid,dim,day,period,d,cut,flag in hits:
        if flag!=64:continue
        sym=candidates[sid]
        fresh=info[sym,dim,day,period]
        old=info[alerts[sym]['old'],dim,day,period]
        check(fresh['paired_index']==old['raw_index'] and old['paired_index']==fresh['raw_index'],'原包配对')
        row=pairs.setdefault((sid,dim,day,period),dict(original=old['key'],latest=fresh['key'],old_line=old['line'],
          new_line=fresh['line'],changed=[f for f in ('assets','revenue','cor','gp') if old['values'][f]!=fresh['values'][f]],
          subject=ids[sid],status='HELD_PRE_MERGER',months=[]))
        row['months'].append([d,cut])
    summary=Counter()
    for (sid,dim,day,period),row in pairs.items():
        data=q("""select accession,form,received_from::varchar,public_at::varchar,vendor_at::varchar,clock_conflict
            from filing_events where family='FISCAL' and cik=? and valid_from=?::date and filed=? order by 1,2,3""",
            [ids[sid],period,day]).fetchall()
        row['sec_candidates']=[list(x) for x in data]
        for _,cut in row['months']:
            states=[in_time(cut,*x[2:5]) if not x[5] else 'CONFLICT' for x in data]
            summary[states[0] if len(states)==1 else ('AMBIGUOUS' if states else 'NO_MATCH')]+=1
    edge='2025-01-31T21:00:01+00:00';late='2025-01-31T16:00:01.000001-05:00'
    check([in_time(edge,*a) for a in [(edge,edge,None),(edge,edge,late),(edge,edge,edge),(late,None,None)]]
        ==['UNKNOWN','LATE','ON_TIME_ONLY','LATE'],'时点边界')
    return list(pairs.values()),summary

def run():
    guard(OUT,4<<30)
    meta,paths,docs=bindings()
    with connect() as db:
        q=expand(db,meta,paths)
        changes,counts,hits=audit(q)
        pairs,times=clock(db,hits)
        rows=[list(x) for x in q('select * from combined where mask<>0 order by 1,2').fetchall()]
        check(len(rows)==len({tuple(x[:2]) for x in rows})==623 and sum(v[3]==0 for v in rows)==38,'复核并集')
        stats=dict(all_obs=346942,previous=585,combined=len(rows),added=len(rows)-585,changes=dict(counts),
          old=327788,current=q('select count(*) from wanted').fetchone()[0],before_end=sum(r[-1]=='ADD' and r[2]<='2025-12-31' for r in changes),
          candidate_pairs=len(pairs),candidate_edges=sum(times.values()),timing=dict(times),
          all_uses_review=sum(x['flagged'] for x in read(CHECK)['counts'].values())+len(rows)-585)
    OUT.mkdir(parents=True,exist_ok=True)
    h=save_new(QUEUE_GP,dict(columns=['security_id','observation_date','cutoff_utc','prior_mask','extra_mask','mask'],
        rows=rows,source=sha(FINAL_REPORT),manual=VERSION,program=sha(SCRIPT),eligible=False))
    result=dict(program=sha(SCRIPT),manual=VERSION,plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,inputs=docs,
        queue=h,stats=stats,delta_columns=['security_id','dimension','date','reportperiod','original','latest','ordinal','lastupdated','kind'],
        delta=[list(x) for x in changes],hit_columns=['security_id','dimension','date','reportperiod','observation_date','cutoff_utc','flag'],
        hits=[list(x) for x in hits],mergers=pairs,eligible=False,applied=0)
    digest=save_new(RESULT,result)
    check(read(RESULT)==result and sha(QUEUE_GP)==h and read(QUEUE_GP)['rows']==rows,'回读')
    print(digest,stats)

if __name__=='__main__':
    with external_output_lock(M/'增量反查.lock'):run()
