"""Verify both temporal axes against source rows, historical corrections and explicit exclusions."""
from collections import Counter
from datetime import datetime,timedelta
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

from center import M,V,guard,sha,read,check,external_output_lock
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import commit,save_new
from asof_evidence import load_events,inspect_events,original_receipt,instant,CERTIFIED
from filing_time import OUT as EVENTS,FISC,CHRON,POLICY as BASE
from filing_clock_bridge import OUT as BRIDGE
from daily_windows import OUT as WIN,configuration
from daily_late import OUT as LATE
from archive_queries import OUT as ARCHIVE,reject

SCRIPT=Path(__file__)
OUT=WORK/'双时间查询复核'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='检验版本回放、报告期与接收区间的端点、迟报与修订的独立隔离，以及当前可用于历史研究的证据。',
 范围='全部定期及管理人申报索引，两个版本接收冲突原件，全体反向日期样本及其每日观察，历史 ZIP 版本查询。',
 输入='历史查询、申报索引、原始时序、原件时钟复读、受控边界反例。',
 判断规则='业务期末按单日区间查询。独立计算同主体及表单族下一次不同接收时刻。修订并不自动使早期版本失效。',
 核验依据='按原始成员、位置及原文逐项比较。SEC 接收只用于核对申报时序，不能授予研究资格。',
 独立验收='按唯一时刻分组再取后继。按接收时刻前一微秒和接收瞬间验证边界。按纽约当地日期核迟到并检查正式视角拒绝读取。',
 输出='时序全量对账、原件时刻争议、受影响观察和版本边界测试。受控数据与真实统计单列。',
 失败恢复='本地只读原件。修复程序后形成新版本，原证据和已登记任务不覆盖。',
 完成条件='对比须精确一致。供应商到达、公开时间和修订生效若缺证，B04 只登记部分。')

def setup():
    full=ARCHIVE/'各版查询.json'
    doc=read(full)
    spec=ARCHIVE/'范围.json'
    check(doc['binding']==sha(spec) and read(spec)['api']==sha(SCRIPT.with_name('asof_evidence.py'))
          and all(sha(ARCHIVE/(k+'.json'))==h for k,h in doc['tables'].items()),'archive results')
    source=WIN/'原始时序.json'
    check(read(source)==configuration(),'late evidence')
    files=[full,spec,source,LATE/'范围.json',EVENTS/'全量时序.json',BRIDGE/'原件复读.json',BRIDGE/'范围.json']
    return dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,
        sources={str(p):sha(p) for p in files},api=sha(SCRIPT.with_name('asof_evidence.py')),
        archive={k:doc[k] for k in ['dated','undated','current']})

def replay(db,cfg):
    results={}
    for family,n in cfg['expected'].items():
        raw=([str(FISC/k/'定期申报.parquet') for k in read(FISC/'申报汇总.json')['parts']] if family=='FISCAL'
             else [str(CHRON/'全索引/登记时序.parquet')])
        db.read_parquet(raw,hive_partitioning=False).create_view('original_rows',replace=True)
        db.execute(f"create or replace temp view events_part as select * from filing_events where family='{family}'")
        db.execute("""create or replace temp table independent as
            select cik,member,ordinal,accessionNumber accession,form,reportDate report_raw,filingDate filed,
              acceptanceDateTime raw_time,acceptanceDateTime::timestamptz received_from,
              try_cast(reportDate as date) valid_from,
              case when right(form,2)='/A' then left(form,length(form)-2) else form end base_form
            from original_rows""")
        fields='cik,member,ordinal,accession,form,report_raw,filed,raw_time,received_from,valid_from,base_form'
        for a,b in [('independent','events_part'),('events_part','independent')]:
            check(not db.sql(f'select {fields} from {a} except all select {fields} from {b} limit 1').fetchall(),'original positions')
        db.execute("""create or replace temp table boundaries as
            with keys as (select cik,valid_from,base_form,received_from, count(*) peers
                           from independent where valid_from is not null group by all)
            select *,lead(received_from) over(partition by cik,valid_from,base_form order by received_from) upper_at
            from keys""")
        row=db.sql(f"""select count(*),countif(e.received_to is distinct from b.upper_at
           or (e.valid_from is not null and (b.peers is null or b.peers<>e.tied))
           or (e.valid_from+interval 1 day)::date is distinct from e.valid_to or e.received_to<=e.received_from),
           countif(e.eligible or e.known_from is not null or e.known_to is not null or ({CERTIFIED})),
           countif(e.received_to is not null),countif(e.amended),countif(e.clock_conflict),countif(e.valid_from is null),
           countif(e.tied>1 and e.valid_from is not null),countif(e.amendment='RESTATEMENT'),countif(e.amendment='NEW HOLDINGS')
           from events_part e left join boundaries b using(cik,base_form,valid_from,received_from)""").fetchall()[0]
        check(row[:3]==(n,0,0),'temporal coverage '+str(row))
        results[family]=dict(zip('rows incorrect_intervals admitted next_stamp amendments clock_conflicts missing_period ties restatements additions'.split(),row,strict=True))
    return results

def headers(db):
    source=read(BRIDGE/'范围.json')
    report=read(BRIDGE/'原件复读.json')
    check(report['binding']==sha(BRIDGE/'范围.json') and source['events']==sha(EVENTS/'全量时序.json')
          and source['program']==sha(SCRIPT.with_name('filing_clock_bridge.py')),'bridge')
    refs={}
    rows=[]
    for key,r in report['records'].items():
        case=source['jobs'][key]
        item=case['job']
        file=Path(r['path'])
        check(r['file']==sha(file) and r['meta']==sha(Path(str(file)+'.json')) and
              r['known_from'] is None and r['eligible'] is False,'original')
        stamp=r['proposed_sec']
        if stamp:
            raw=r['clock'] if r['kind']=='full' else r['clock'][0]
            check(instant(stamp).astimezone(ZoneInfo('America/New_York')).strftime('%Y%m%d%H%M%S')==raw,
                  'direct NY clock')
        rows.append((item['cik'],item['acc'],case['family'],case['period'],case['stamp'],stamp))
        refs[case['family'],r['status']]=item['cik'],item['acc'],case['period'],stamp
    db.execute('create temp table originals(cik varchar,accession varchar,family varchar,period varchar,stamp varchar,proposal varchar)')
    db.executemany('insert into originals values(?,?,?,?,?,?)',rows)
    n,extra,pre,post,unknown=db.sql("""select count(*),countif(f.cik is null or o.cik is null or o.period<>f.report_raw or o.stamp<>f.raw_time),
      countif(o.proposal::timestamptz>f.received_from),countif(o.proposal::timestamptz<f.received_from),countif(o.proposal is null)
      from (select * from filing_events where clock_conflict) f full join originals o using(cik,accession,family)""").fetchall()[0]
    check(n==len(rows) and not extra,'missing original key')
    for cik,acc,period,stamp in refs.values():
        if not stamp:
            reject(lambda:original_receipt(cik,acc,period,'2026-12-13T00:00:00Z'))
            continue
        check(original_receipt(cik,acc,period,stamp)['evidence'] and
          not original_receipt(cik,acc,period,instant(stamp)-timedelta(microseconds=1))['evidence'],'header boundary')
    return dict(keys=n,index_earlier=pre,index_later=post,missing_clock=unknown,matched=n-pre-post-unknown)

def late(db):
    jobs=read(LATE/'范围.json')['jobs']
    admitted=read(WIN/'原始时序.json')['cases']
    rows=[(j['cik'],j['acc'],j['period_end'],d,admitted[j['acc']]['utc']) for j in jobs for d in j['observations']]
    db.execute('create temp table dates(cik varchar,accession varchar,period date,observation date,ts timestamptz)')
    db.executemany('insert into dates values(?,?,?,?,?)',rows)
    out=db.sql(f"""select count(*),count(distinct d.accession),countif(d.period is distinct from e.valid_from
        or d.ts is distinct from coalesce(o.proposal::timestamptz,e.received_from)),countif(clock_conflict),
        countif(d.ts<((d.observation+1)::timestamp at time zone 'America/New_York')),
        countif(({CERTIFIED}) and e.known_from<((d.observation+1)::timestamp at time zone 'America/New_York'))
        from dates d left join filing_events e on d.cik=e.cik and d.accession=e.accession and e.family='FISCAL'
        left join originals o on d.cik=o.cik and d.accession=o.accession and o.family=e.family""").fetchall()[0]
    check(out[:3]==(len(rows),len(jobs),0) and out[4:]==(0,0),'early admission '+str(out))
    return dict(filings=len(jobs),observations=len(rows),research=sum(j['research'] for j in jobs),
                before_day_end=out[4],admitted=out[5],disputed_observations=out[3])

def samples(db):
    results={}
    for kind,filter_ in [('periodic',"family='FISCAL' and amended"),('addition',"amendment='NEW HOLDINGS'"),
                         ('restated',"amendment='RESTATEMENT'")]:
        row=db.sql(f"""select family,cik,base_form,valid_from,received_from,accession from filing_events
          where {filter_} and not amendment_without_prior and tied=1 and not clock_conflict and not late_day
          order by received_from desc,accession,cik limit 1""").fetchall()[0]
        key=row[:4]
        t=row[4]
        before=inspect_events(db,*key,mode='INDEX_RECEIPT',cutoff=t-timedelta(microseconds=1))['evidence']
        after=inspect_events(db,*key,mode='INDEX_RECEIPT',cutoff=t)['evidence']
        check(before and all(r[0]!=row[5] and r[3]<t for r in before) and len(after)==1 and
              after[0][0]==row[5] and after[0][3]==t,'revision boundary')
        reject(lambda:inspect_events(db,*key,mode='AS_KNOWN',cutoff=t))
        reject(lambda:inspect_events(db,*key,mode='LATEST_VERIFIED'))
        results[kind]=dict(old=[r[0] for r in before],next=row[5],instant=t.isoformat(),admitted=False)
    return results

def controls():
    # Isolated fixtures never enter the real ledger or eligibility counts.
    with connect() as db:
        db.execute("set timezone='UTC'")
        db.execute("""create temp table filing_events as select 'FISCAL' family,'0000000001' cik,'10-Q' base_form,
          accession,accession member,'1' ordinal,if(rev,'10-Q/A','10-Q') as form, date '2020-03-31' valid_from,
          date '2020-04-01' valid_to, received::timestamptz received_from,
          received::timestamptz public_at, since::timestamptz vendor_at, since::timestamptz known_from,
          stop::timestamptz known_to, if(rev,since::timestamptz,null) revised_at, rev amended,accession source_version,
          false clock_conflict,false period_after_filed,false late_archive,true eligible,'A' availability_quality
          from (values ('ORIG','2020-04-03 18:00:00Z','2020-04-03 20:00:00Z','2020-06-10 22:00:00Z',false),
                       ('REVISED','2020-06-09 23:00:00Z','2020-06-10 22:00:00Z',NULL,true))
               a(accession,received,since,stop,rev)""")
        def get(t,day='2020-03-31'):
            return inspect_events(db,'FISCAL','0000000001','10-Q',day,mode='LATEST_VERIFIED' if t is None else 'AS_KNOWN',
                                  cutoff=t)['evidence'][0][0]
        for t in ['2020-04-03T19:59:59Z','2020-04-03T20:00:00']:
            reject(lambda:get(t))
        end='2020-06-10T22:00:00Z'
        check(get('2020-04-03T20:00:00Z')==get('2020-06-10T21:59:59.999999Z')=='ORIG'
              and get(end)==get(None)==get('2020-06-11T00:00:00+02:00')=='REVISED','bitemporal transition')
        reject(lambda:get(end,'2020-04-01'))
        reject(lambda:get(end,'2020-03-30'))
        for edit in ['public_at=null','vendor_at=null','vendor_at=known_from+interval 1 day',
                     'received_from=known_from+interval 1 second','revised_at=null','known_from=null',
                     "availability_quality='D'",'eligible=false','clock_conflict=true','source_version=null']:
            db.execute('begin')
            db.execute('update filing_events set '+edit+" where amended")
            reject(lambda:get(end))
            reject(lambda:get(None))
            db.execute('rollback')
        db.execute('update filing_events set known_to=null')
        reject(lambda:get(end))
        reject(lambda:get(None))
    return 'PASS'

def run(register):
    guard(OUT,6<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=setup()
    binding=save_new(OUT/'范围.json',cfg)
    test=controls()
    with connect() as db:
        spec=load_events(db)
        result=replay(db,spec)
        original=headers(db)
        timing=late(db)
        trials=samples(db)
    check(sha(SCRIPT)==cfg['program'] and all(sha(Path(p))==h for p,h in cfg['sources'].items()),'input drift')
    receipt=OUT/'查询验收.json'
    result=dict(plan=sha(PLAN),snapshot=V,version=RULE,binding=binding,real=result,clock=original,late=timing,
          revisions=trials,fixtures=test,states={'B04':'PARTIAL'},eligible=False,published=False,
          limits='历史包可以按版本查询。SEC 接收线索不能代替真实可用时间。供应商到达、公开与修订生效未齐，未产生正式可用记录。')
    print(receipt,save_new(receipt,result),result['real'],original,timing,trials,flush=True)
    if register:
        commit({'B04':('PARTIAL',receipt)})

if __name__=='__main__':
    check(sys.argv[1:] in ([],['--register']),'options')
    with external_output_lock(M/'双时间查询.lock'):
        run('--register' in sys.argv)
