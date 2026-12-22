"""Reconcile D008 to issuer submissions in both directions, preserving unmatched and non-comparable keys."""
from collections import Counter
import csv
from pathlib import Path
import sys
import tempfile

from center import M,V,check,guard,read,sha,external_output_lock
from governance import WORK,PLAN,QUEUE,RULE
from evidence import acquisition,save_new
from normalize import connect
from quote_check import checked_manifest
from event_sources import OUT as SOURCES,SCRIPT as EXTRACT
from issuer_conflicts import ROOT as RISKS
from security_timeline import FILES
from security_replay import OUT as REPLAY

SCRIPT=Path(__file__)
OUT=WORK/'事件双向比对'/sha(SCRIPT)[:16]
GROUPS=['Q09','Q14','Q19','Q21','Q22']
OLD={'1':'51','2':'21','3':'13','4':'40','5':'81','6':'52','7':'91','8':'53','9':'71','10':'55','11':'54','12':'22','13':'15'}
FORMS={'SC 13G':'34','SCHEDULE 13G':'34','SC 13D':'35','SCHEDULE 13D':'35','NT 10-Q':'36','NT 10-K':'36',
       'SC TO-T':'37','SC TO-I':'37'}
AUTHORITY=['https://www.sec.gov/rules-regulations/2004/03/additional-form-8-k-disclosure-requirements-acceleration-filing-date',
           'https://www.sec.gov/files/form8-k.pdf']
POLICY={
'目标':'将供应商公司事件逐个代码与全部同主体同日的 SEC 申报线索对照，双向保留无对应键。',
'范围':'D008 所有年份和全部申报线索，含修订、历史退市证券、多股类及未见行情的日期。原件按 SEC 年份放入分区。',
'业务边界':'同主体同日只说明存在可查线索，未证实具体股类、受益人角色、交易生效或当时可知时间。禁止正式使用。',
'输入':'供应商事件、描述与事件代码字典，已核对主档与身份冲突，原始 SEC 表单元数据、项目与接收时间。',
'输出':'逐申报项目、主体日双向差集、逐证券逐代码对照。保留原始时点及可用性未知，不自动填充。',
'判断规则':'按旧整数项目、现代小数项目及独立表单分别生成候选含义，限定字典范围。旧 12 对照业绩 22。1.05 与旧 13 不同。保留修订和多申报。同申报号同主体完全相同的跨卷元数据按一份计数，保留全部源位置。时间例外按纽约当地日期检查。无对应时区分过期、未覆盖、未知及部分一致。',
'核验依据':'SEC 2004 年 Form 8-K 修订说明、当前表单和供应商原始字典，按申报日比较，不借用财务期末和接收日期。',
'容差':'事件号、候选 CIK、申报日精确；年份和行数不能有遗漏。不将同一天内多次披露当成单一申报。',
'异常分类':'旧版定义冲突、无直接映射、申报侧无键、供应商侧无键、同日混合、证券身份冲突和供应商时间未知分别记录。',
'修复方法':'回读单一申报原件、主档、日期和字典，确认记录唯一性再建立字段级更正与回退依据。',
'修复边界':'不将所有 21 改为 22，真实旧项目 2 仍对应资产处置。不得因同日异码自动补行，不将新版 1.05 误作历史 15。',
'关联影响':'B02、B04、Q09、Q14、Q19、Q21、Q22，向下涉及主体归属、事件窗口和筛选输入。',
'独立验收':'原始 ZIP 逐证券日回查、按另一套规则独立重放，覆盖旧 2 与 12、混合、同日、修订、空值、错配、跨年和不可比表单。',
'失败恢复':'按年度核源、写入临时分区、原子改名。完成项核文件摘要后复用，规则与版本变更另存。',
'完成条件':'原键、代码、来源和分区双向守恒，含归档末日之后的供应商键。证据不足均保持限制，仅可部分登记。',
'持续维护':'新申报、更正、重述或映射表变化时复查受影响键、版本、主体及下游。'}
def scope():
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'frozen jobs')
    proof=acquisition()['tables']
    paths={t:checked_manifest(t,proof) for t in ('events','descriptions')}
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[j for j in csv.DictReader(f) if j['dataset']=='events' and j['parent'] in GROUPS]
    for group in GROUPS:
        check({j['input']:j['expected_sha256'] for j in jobs if j['parent']==group}==paths['events'],'partition ids')
    raw=SOURCES/'事件源.json'
    src=read(raw)
    rule=SOURCES/'范围.json'
    check(src['rule']==sha(rule) and read(rule)['program']==sha(EXTRACT) and read(rule)['plan']==sha(PLAN),'issuer extraction')
    full=REPLAY/'证券历史核验.json'
    cfg=REPLAY/'范围.json'
    check(read(full)['rule']==sha(cfg) and read(cfg)['plan']==sha(PLAN) and read(cfg)['paths']['events']==paths['events'],'security coverage')
    linked={}
    for p,f in [(FILES/'区间.json','master.parquet'),(RISKS/'独立核对.json','risk.parquet')]:
        check(read(cfg)['dependencies'][str(p)]==sha(p) and read(p)['files'][f]==sha(p.parent/f),'identity evidence')
        linked[str(p.parent/f)]=sha(p.parent/f)
    files={}
    for k,h in src['parts'].items():
        p=SOURCES/k/'回读.json'
        q=p.parent/'events.parquet'
        check(h==sha(p) and read(p)['source']==sha(q) and read(p)['rule']==src['rule'],'EDGAR part')
        files[str(q)]=read(p)['source']
    return dict(program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),policy=POLICY,old=OLD,forms=FORMS,authority=AUTHORITY,
        jobs=[j['id'] for j in jobs],files=files,source=sha(raw),coverage=src['counts']['selected'],proof=sha(full),
        identity=linked,paths=paths,inputs={t:proof[t] for t in paths})

def views(db,cfg):
    db.execute("set timezone='UTC'")
    for t,paths in [('sec',cfg['files']),*cfg['paths'].items()]:
        db.read_parquet(list(paths),hive_partitioning=False).create_view(t)
    for p in cfg['identity']:
        db.read_parquet(p,hive_partitioning=False).create_view(Path(p).stem)
    db.execute("""create temp table codebook as select indicator as code,title from descriptions where "table"='eventcodes'""")
    db.execute("create temp table rulebook(k varchar primary key,code varchar)")
    db.executemany("insert into rulebook values (?,?)",list(OLD.items())+list(FORMS.items()))
    db.execute("""create temp table ids as select m.ticker,m.security_id,m.cik,m.lo,m.hi,m.cik_size,r.link_state
        from master m join risk r on m.security_id=r.security_id and m.ticker=r.ticker and m.cik is not distinct from r.cik""")
    n=db.sql('select count(*) from master').fetchall()[0][0]
    check(db.sql("select count(*),count(distinct ticker) from ids").fetchall()[0]==(n,n),'id bijection')
    check(db.sql("select count(*)=count(distinct code) from codebook").fetchall()[0][0],'codebook')
    check(db.sql("""select count(*),count(try_cast(filingDate as date)),count(try_cast(acceptanceDateTime as timestamptz))
                     from sec""").fetchall()[0]==(cfg['coverage'],)*3,'SEC time coverage')
    check(db.sql("select count(*),count(try_cast(date as date)) from events").fetchall()[0]==(cfg['inputs']['events']['rows'],)*2,'event keys')
    check(not db.sql("""select 1 from sec group by cik,accessionNumber having
        count(distinct (form,items,filingDate,reportDate,acceptanceDateTime,primaryDocument,fileNumber))>1 limit 1""").fetchall(),'conflicting duplicate')
    db.execute("""create temp table span as select min(filingDate) first_sec,max(filingDate) last_sec from sec""")

def groups(db):
    out={}
    for t,col in [('sec','filingDate'),('events','date')]:
        for year,n in db.sql(f"select left({col},4),count(*) from {t} group by 1").fetchall():
            out.setdefault(year,dict(sec=0,events=0))[t]=n
    return dict(sorted(out.items()))

def materialize(db,year):
    db.execute("""create or replace temp table batch as select *,ends_with(form,'/A') amendment,
              regexp_replace(form,'/A$','') base,try_cast(acceptanceDateTime as timestamptz) accepted_utc
              from sec where left(filingDate,4)=?""",[year])
    db.execute("""create or replace temp table filed as
      with atoms as (select *,unnest(case when base='8-K' then string_split(coalesce(items,''),',') else [base] end) as part from batch),
      labels as (select a.*,case when a.base='8-K' and regexp_full_match(part,'[1-9][.]0[1-9]') and part<>'1.05'
                            then replace(part,'.0','') else b.code end hint
                    from atoms a left join rulebook b on b.k=a.part)
      select a.cik,member,ordinal,accessionNumber,form,amendment,filingDate,reportDate,acceptanceDateTime,
          accepted_utc,part,c.code,case when c.code is null then 'NO_RULE' when base<>'8-K' then 'FORM'
          when contains(part,'.') then 'CURRENT' else 'LEGACY' end as family,
          cast(null as timestamptz) vendor_available_at, false eligible
      from labels a left join codebook c on c.code=a.hint""")
    db.execute("""create or replace temp table points as
        select e.ticker,e.date,e.eventcodes,i.security_id,i.cik,i.cik_size,i.link_state,
        case when lo is null then 'NO_QUOTES' when date<lo then 'BEFORE' when date>hi then 'AFTER' else 'IN_RANGE' end as window_state,
        unnest(string_split(e.eventcodes,'|')) code from events e left join ids i using(ticker)
        where left(e.date,4)=?""",[year])
    db.execute("""create or replace temp table by_day as
      with stat as (select cik,filingDate,count(distinct accessionNumber) filings,count(distinct accessionNumber) filter(where amendment) amendments,min(accepted_utc) first_accept,
         max(accepted_utc) last_accept from batch group by 1,2),
      proposed as (select cik,filingDate,list_sort(list(distinct code) filter(where code is not null)) expected,
          sum((code is null)::int) unmapped, bool_or(part='12') legacy12,bool_or(part='2') legacy2,
          bool_or(part='1.05') cyber from filed group by 1,2),
      got as (select cik,date as filingDate,count(distinct ticker) securities,list_sort(list(distinct code)) observed
                 from points group by 1,2)
      select *,case when filings is null then 'VENDOR_ONLY' when securities is null then 'SEC_ONLY'
                when expected is null then 'NO_RULE' when unmapped>0 then 'INCOMPLETE'
                when expected=observed then 'CODES_AGREE' else 'DIFFERENT' end comparison
        from (stat join proposed using(cik,filingDate)) full join got using(cik,filingDate)""")
    db.execute("""create or replace temp table observed as
       select p.*,d.comparison,d.filings,d.amendments,d.first_accept,d.last_accept,d.legacy12,d.legacy2,d.cyber,
          case when cb.code is null then 'UNDEFINED' when p.cik is null then 'NO_CIK'
            when p.date>last_sec or p.date<first_sec then 'OUTSIDE_ARCHIVE'
            when d.filings is null then 'NO_FILING' when list_contains(d.expected,p.code) then 'SAME_CODE'
            when d.unmapped>0 then 'UNMAPPED' else 'UNEXPLAINED' end support,
          case when p.link_state='E' then 'E' else 'D' end as identity_quality,
          cast(null as timestamptz) vendor_available_at, false eligible
       from points p cross join span left join by_day d on d.cik=p.cik and p.date=d.filingDate
       left join codebook cb on cb.code=p.code""")

def report(db,folder,year,counts,rule):
    materialize(db,year)
    q=lambda sql:db.sql(sql).fetchall()[0][0]
    def tally(t,col):
        return dict(db.sql(f'select {col},count(*) from {t} group by 1').fetchall())
    checks=dict(events=q("select count(distinct (ticker,date)) from observed"),sec=q("select count(*) from batch"),
        points=q("select count(*) from observed"),items=q("select count(*) from filed"),
        unique_keys=q("select count(distinct (cik,accessionNumber)) from batch"),amendment=q("select count(distinct (cik,accessionNumber)) from batch where amendment"),old12=q("select count(*) from observed where legacy12 and not legacy2 and code='21'"),
        old12_single_report=q("""select count(*) from observed where legacy12 and not legacy2 and eventcodes='21' and filings=1
             and amendments=0 and cik_size=1 and link_state<>'E' and window_state='IN_RANGE'"""),
        current105=q("select count(*) from filed where part='1.05'"),
        receipt_after_filing_ny=q("select count(distinct (cik,accessionNumber)) from batch where strftime(accepted_utc at time zone 'America/New_York','%Y-%m-%d')>filingDate"),
        disputed=q("select count(distinct (ticker,date)) from observed where link_state='E'"))
    check(all(checks[k]==v for k,v in counts.items()) and q("select count(*) from points")==checks['points']
          and q("select count(*) from filed where part='1.05' and code is not null")==0,'key reconciliation')
    files={}
    for table in ('filed','by_day','observed'):
        path=folder/(table+'.parquet')
        db.execute(f'copy {table} to ? (format parquet,compression zstd)',[str(path)])
        db.read_parquet(str(path),hive_partitioning=False).create_view('persisted',replace=True)
        for a,b in [(table,'persisted'),('persisted',table)]:
            check(q(f'select count(*) from (select * from {a} except all select * from {b})')==0,'persistence')
        files[path.name]=sha(path)
    save_new(folder/'回读.json',dict(rule=rule,year=year,checks=checks,files=files,
            families=tally('filed','family'),days=tally('by_day','comparison'),observed=tally('observed','support')))

def run(trial):
    guard(OUT,7<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=scope()
    rule=save_new(OUT/'范围.json',cfg)
    with connect() as db:
        views(db,cfg)
        years=groups(db)
        parts={}
        totals={k:Counter() for k in ['checks','families','days','observed']}
        for y,counts in years.items():
            if trial and y not in (min(years),'2004','2024',max(years)):
                continue
            dest=OUT/y
            if not dest.exists():
                guard(dest,4<<30)
                with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                    report(db,Path(tmp),y,counts,rule)
                    Path(tmp).rename(dest)
            ref=dest/'回读.json'
            data=read(ref)
            check(data['rule']==rule and data['year']==y and all(sha(dest/k)==h for k,h in data['files'].items()),'part')
            parts[y]=sha(ref)
            for k in totals:
                totals[k].update(data[k])
            if trial or len(parts)%10==0:
                print(y,dict(totals['checks']),flush=True)
        if trial:
            return
        check(cfg==scope() and totals['checks']['events']==cfg['inputs']['events']['rows'] and
            totals['checks']['sec']==cfg['coverage'] and len(parts)==len(years),'coverage')
        print(save_new(OUT/'双向核对.json',dict(rule=rule,totals=totals,years=years,parts=parts,eligible=False)),totals)

if __name__=='__main__':
    with external_output_lock(M/'事件双向核对.lock'):
        check(sys.argv[1:] in ([],['--trial']),'usage')
        run('--trial' in sys.argv)
