"""Locate timing risk in the financial snapshot and archived monthly references. No factor is recomputed."""
import csv
import json
import tempfile
import zipfile
from pathlib import Path

from center import M,O,V,guard,sha,read,check,external_output_lock
from evidence import save_new,acquisition
from governance import PLAN,QUEUE,WORK,RULE
from normalize import connect
from quote_check import checked_manifest
from security_timeline import FILES
from issuer_conflicts import ROOT as RISK
from gp_lineage import gp,lib
from fiscal_headers import GUIDE,OUT as HDR,targets
from fiscal_disclosures import OUT as SEC, SUP, SELECT
from sec_clock_replay import OUT as CLOCK

SCRIPT=Path(__file__)
OUT=WORK/'财报时间影响'/sha(SCRIPT)[:16]
POLICY=dict(GUIDE,目标='核对全部财报分区的定期申报线索，回查已有月末引用是否与时间争议交叉。',
 范围='全部财务快照、既有发行人范围定期报表及修订、既有 132 个月毛利资产试算的全部年度和季度引用。',
 输入='财务表版本、身份风险、两版 SEC 索引、已封存的时间争议、原试算分支与源记录。',
 输出='逐键证据层级、按维度分母及缺口、历史分支引用、两版在截止时的差异。均不可直接使用。',
 判断规则='按永久证券号取主体线索，按实际报表期与登记日核对。AR 同期同日是候选，MR 期间匹配仍缺重述版本。保留多报、跨表单、季末年报及主体冲突。',
 业务边界='CIK、日期或表单相同不足以证明同一会计主体、财务字段、供应商到达或已具使用资格。未找到定期报表并不证明源数据缺失。日内对照不能排除其他月末可用性错误。',
 容差='不放宽日期、不替换时间、不假设延迟。对争议分别按原始两版 UTC 对照历史截止。',独立验收='复查源证券编号、原始引用分支和序号。核全期原行和输出键双向差异。用第二条读取路径核对有值引用和未采用引用。',
 关联影响='Q14、Q19、Q21、Q22。ARQ、ARY、ART、MRQ、MRY、MRT 分开。间接引用或仅期间相同单列。',修复方法='对共同财报和争议原件进一步取证，独立证明归属及版本后再处理。',修复边界='不重算历史值，不核准任何数据、输入或策略。',
 失败恢复='核对每个原分区和月度输入，原子落盘，规则变化保留旧版。',完成条件='全体记录、来源和历史引用对账，争议定位到原件，未解决范围保留。')

def inputs():
    proof=acquisition()['tables']
    files=checked_manifest('fundamentals',proof)
    check(read(PLAN)['artifacts'][QUEUE.name]==sha(QUEUE),'queue')
    with QUEUE.open(encoding='utf-8-sig') as stream:
        jobs=[r for r in csv.DictReader(stream) if r['dataset']=='fundamentals' and r['parent'] in ('Q14','Q19','Q22')]
    for code in ('Q14','Q19','Q22'):
        part=[j for j in jobs if j['parent']==code]
        check(len(part)==len(files) and {j['input']:j['expected_sha256'] for j in part}==files,code)
    ledger=read(SEC/'申报汇总.json')
    check(ledger['rule']==sha(SEC/'范围.json') and read(SEC/'范围.json')['summary']==sha(SUP/'新包/汇总.json'),'source')
    sec={}
    for k,h in ledger['parts'].items():
        folder=SEC/k
        ref=folder/'回读.json'
        data=folder/'定期申报.parquet'
        check(sha(ref)==h and read(ref)['binding']==ledger['rule'] and sha(data)==read(ref)['file'],'SEC segment')
        sec[str(data)]=sha(data)
    check(read(HDR/'任务.json')==targets(),'dispute list')
    idx=lib/'公共输入/财报/毛利资产-v1/版本索引.json'
    check(sha(idx)==read(gp/'输入.json')['pins'][str(idx)],'archived inputs')
    fact=read(idx)['pins']['财报版本']
    check(sha(Path(fact['path']))==fact['sha256'],'archived financial rows')
    refs=[FILES/'区间.json',RISK/'独立核对.json',idx,gp/'输入.json',SEC/'申报汇总.json',HDR/'任务.json',SUP/'原包/范围.json',
        CLOCK/'隔离/接收时点冲突.parquet']
    for obj,p in [(refs[0],FILES/'master.parquet'),(refs[1],RISK/'risk.parquet')]:
        check(sha(p)==read(obj)['files'][p.name],'issuer evidence')
        refs.append(p)
    paths={}
    rows=0
    binding=sha(gp/'输入.json')
    for year in range(2015,2026):
        for month in range(1,13):
            period=f'{year}-{month:02d}'
            path=gp/(period+'.parquet')
            ref=path.with_suffix('.json')
            receipt=read(ref)
            check(receipt['month']==period and receipt['binding']==binding and
                  receipt['path']==str(path) and receipt['sha256']==sha(path),'month '+period)
            paths[str(path)]=receipt['sha256']
            refs.append(ref)
            rows+=receipt['rows']
    return dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,
      references={str(p):sha(p) for p in refs},files=files,tasks=[j['id'] for j in jobs],source=proof['fundamentals'],
      fact=fact,months=paths,rows=rows,sec=sec)

def original(db):
    base=read(SUP/'原包/范围.json')['reference']
    file=Path(base['path'])
    check(sha(file)==base['digest'],'previous SEC package')
    groups={}
    for row in db.execute('select cik,accession,member_old,row_old,stamp_old,form_old,filed_old from disputes').fetchall():
        groups.setdefault(row[2],[]).append(row)
    periods=[]
    with zipfile.ZipFile(file) as z:
        for name,items in groups.items():
            obj=json.loads(z.read(name))
            data=obj['filings']['recent'] if 'filings' in obj else obj
            for cik,acc,_,pos,stamp,form,filed in items:
                index=int(pos)
                check(name.startswith('CIK'+cik) and [data[k][index] for k in ('accessionNumber','acceptanceDateTime',
                     'form','filingDate')]==[acc,stamp,form,filed],'old locator')
                periods.append([cik,acc,data['reportDate'][index]])
    db.execute('create temp table before_period(cik varchar,accession varchar,old_report varchar)')
    db.executemany('insert into before_period values (?,?,?)',periods)

def execute(db,dest,settings):
    sql=db.execute
    def row(query):
        return sql(query).fetchone()
    def report(query):
        cur=sql(query)
        return [dict(zip([c[0] for c in cur.description],r)) for r in cur.fetchall()]
    sql("set timezone='UTC'")
    for name,src in [('financial',list(settings['files'])),('statements',list(settings['sec'])),('master',str(FILES/'master.parquet')),
       ('risk',str(RISK/'risk.parquet')),('clock_data',str(CLOCK/'隔离/接收时点冲突.parquet')),
       ('historical',settings['fact']['path']),('prior',list(settings['months']))]:
        db.read_parquet(src,hive_partitioning=False).create_view(name)
    sql("""create temp table mapping as select m.ticker,m.security_id,m.cik,m.cik_size,r.link_state from master m
        join risk r on r.security_id=m.security_id and r.ticker=m.ticker and r.cik is not distinct from m.cik""")
    check(row('select count(*),count(distinct ticker),count(distinct security_id) from mapping')==
          row('select count(*),count(*),count(*) from master'),'unique candidates')
    sql("""create temp table disputes as select t.*,s.reportDate,s.primaryDocument from clock_data t
      join statements s on s.cik=t.cik and t.accession=s.accessionNumber and t.member_new=s.member and t.row_new=s.ordinal
      and t.stamp_new=s.acceptanceDateTime and t.form_new=s.form and t.filed_new=s.filingDate""")
    expected=sql('select count(*) from clock_data where form_new in ? or form_old in ?',[sorted(SELECT),sorted(SELECT)]).fetchone()[0]
    check(row('select count(*),count(distinct (cik,accession)) from disputes')==(expected,expected) and set(sql("select cik,accession from disputes where form_old in ('10-K','10-K/A','10-Q','10-Q/A')").fetchall())=={(i['cik'],i['acc']) for i in read(HDR/'任务.json')['jobs']},'target locators')
    original(db)
    sql("""create temp table clocks as select d.*,b.old_report,
       d.reportDate is distinct from b.old_report period_changed from disputes d join before_period b using(cik,accession)""")
    check(row('select count(*) from clocks')[0]==expected,'previous locators')
    sql("""create temp table filings as select distinct cik,accessionNumber,reportDate,filingDate,form,acceptanceDateTime,
        primaryDocument from statements""")
    check(row('select count(*),count(distinct(cik,accessionNumber)) from filings')[0]==row('select count(distinct(cik,accessionNumber)) from filings')[0],'duplicate conflicts')
    sql("""create temp table per_period as select f.cik,f.reportDate,count(*) period_count,count(c.accession) disputed_period
         from filings f left join clocks c on c.cik=f.cik and c.accession=f.accessionNumber
         group by 1,2""")
    sql("""create temp table per_day as select f.cik,f.reportDate,f.filingDate,count(*) same_day,
         count(c.accession) disputed_day, min(f.accessionNumber) filter(where f.accessionNumber is not null) possible_id,
         countif(ends_with(f.form,'/A')) amendments from filings f left join clocks c on c.cik=f.cik
         and c.accession=f.accessionNumber group by 1,2,3""")
    sql("""create temp table coverage as select f.ticker,f.dimension,f.date,f.reportperiod,m.security_id,m.cik,
       m.cik_size,m.link_state,p.period_count,p.disputed_period,
       a.same_day,a.disputed_day,a.amendments,if(a.same_day=1,a.possible_id,null) possible_id,
       case when m.cik is null then 'NO_CIK' when p.period_count is null then 'NO_PERIOD'
            when starts_with(f.dimension,'MR') then 'REVISION_UNKNOWN' when a.same_day is null then 'PERIOD_ONLY'
            when a.same_day>1 then 'MULTIPLE' else 'ONE_DATE_CANDIDATE' end matching,
       false eligible,cast(null as timestamptz) vendor_available_at
       from financial f join mapping m using(ticker) left join per_period p on p.cik=m.cik and p.reportDate=f.reportperiod
       left join per_day a on a.cik=m.cik and a.reportDate=f.reportperiod and a.filingDate=f.date and starts_with(f.dimension,'AR')""")
    n=settings['source']['rows']
    check(row('select count(*),count(distinct(ticker,dimension,date,reportperiod)) from coverage')==(n,n),'financial keys')
    for left,right in [('financial','coverage'),('coverage','financial')]:
        check(not sql(f'select ticker,dimension,date,reportperiod from {left} except all select ticker,dimension,date,reportperiod from {right} limit 1').fetchall(),'key coverage')
    check(row('select count(*),count(distinct(security_id,observation_date)) from prior')==(settings['rows'],)*2,'months')
    check(row('select count(*),count(distinct ordinal) from historical')==(settings['fact']['rows'],)*2,'resolution')
    sql("""create temp table refs as with exploded as
         (select security_id,observation_date,'ARY' branch,unnest(annual_ordinals) ord from prior union all
          select security_id,observation_date,'ARQ' branch,unnest(quarter_ordinals) ord from prior)
         select r.*,h.ticker,h.date,h.reportperiod,m.cik,m.link_state,m.cik_size
         from exploded r join historical h on r.ord=h.ordinal and r.security_id=h.security_id and r.branch=h.dimension
         join mapping m on m.security_id=r.security_id""")
    check(row('select count(*) from refs')==row('select sum(coalesce(len(annual_ordinals),0)+coalesce(len(quarter_ordinals),0)) from prior'),'reference count')
    sql("""create temp table impact as
        select r.*,c.accession,c.filed_old,c.reportDate,c.old_report,c.form_old,c.period_changed,
          c.prior_at,c.current_at,p.cutoff_utc,r.date=c.filed_old and r.reportperiod=c.reportDate and
          not c.period_changed exact_dates,r.reportperiod=c.reportDate period_match,r.date=c.filed_old day_match,
          (c.prior_at<=p.cutoff_utc::timestamptz)<>(c.current_at<=p.cutoff_utc::timestamptz) crosses,
          case when p.modeled_ratio is null then 'NO_VALUE' when p.route<>r.branch then 'OTHER_BRANCH'
              when p.reportperiod=r.reportperiod then 'SAME_PERIOD' else 'WINDOW' end dependency,false eligible
        from refs r join prior p using(security_id,observation_date) join clocks c on c.cik=r.cik and
         (c.reportDate=r.reportperiod or c.old_report=r.reportperiod or c.filed_old=r.date)""")
    stats=dict(rows=n,months=len(settings['months']),prior_rows=settings['rows'],source_rows=settings['fact']['rows'],
       references=row('select count(*) from refs')[0],clocks=expected,period_drift=row('select countif(period_changed) from clocks')[0],
       coverage=report("""select dimension,matching,count(*) n,countif(link_state='E') conflict,countif(cik_size>1 and cik is not null) shared_id,
         countif(disputed_period>0) disputed_period,countif(disputed_day>0) disputed_same_day from coverage group by 1,2 order by 1,2"""),
       impact=report("""select exact_dates,dependency,count(*) links,count(distinct accession) reports,
         count(distinct (security_id,observation_date)) observations,countif(crosses) crosses from impact group by 1,2 order by 1,2"""),
       overlap=report("""select count(distinct (security_id,observation_date)) observations,count(distinct security_id) securities,
         count(distinct accession) reports,countif(crosses) crosses from impact where exact_dates and dependency in ('SAME_PERIOD','WINDOW')""")[0])
    for name,table in [('争议定位','clocks'),('快照逐键','coverage'),('原试算引用','impact')]:
        destfile=dest/(name+'.parquet')
        sql(f'copy {table} to ? (format parquet,compression zstd)',[str(destfile)])
        check(row(f'select count(*) from {table}')==sql('select count(*) from read_parquet(?)',[str(destfile)]).fetchone(),'saved rows')
    return stats

def run():
    guard(OUT,5<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=inputs()
    key=save_new(OUT/'依据.json',cfg)
    dest=OUT/'回查'
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            path=Path(tmp)/'回查'
            path.mkdir()
            stats=execute(db,path,cfg)
            check(sha(SCRIPT)==cfg['program'],'program changed')
            save_new(path/'回读.json',dict(binding=key,stats=stats,files={f.name:sha(f) for f in path.glob('*.parquet')},eligible=False))
            path.rename(dest)
    doc=read(dest/'回读.json')
    check(doc['binding']==key and all(sha(dest/n)==v for n,v in doc['files'].items()),'readback')
    print({k:v for k,v in doc['stats'].items() if k!='coverage'})

if __name__=='__main__':
    with external_output_lock(M/'财报影响.lock'):
        run()
