"""Point-in-time evidence for dated filings. A receipt at the SEC is not vendor delivery."""
from pathlib import Path
import tempfile

from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from fiscal_disclosures import OUT as FISC,SUP
from form13_chronology import OUT as CHRON
from form13_availability import OUT as MANAGERS,filings
from form13_supplement import ROOT as EXTRA
from form13_index import OUT as BULK
from sec_snapshot import verify as verify_issuer,RECEIPT
from sec_clock_replay import OUT as CLOCK
from vintage_restore import POLICY as BASE,utc

SCRIPT=Path(__file__)
OUT=WORK/'双时间申报账'/sha(SCRIPT)[:16]
POLICY=dict(BASE,
  目标='逐份区分报告期末、登记、接收、公开、供应商交付、修订与取得。核实不同截止日能看到的申报序列。',
  范围='既有全体定期财报及管理人索引。保留重复位置、无报告期、联合申报和全部修订。原包随各自覆盖日冻结。',
  业务边界='业务轴按报告期末这个日期查询，仅表示报告所属日。接收顺序仅为索引观察，不能表明市场已知或修订已取代原披露。',
  输入='绑定定期申报原件索引、管理人索引、13F 报告提取、冲突隔离与原始版本。',
  输出='按原始成员和记录位置保存接收区间、冲突、多版本、缺证、来源版本和原始时区。主体关联及实际可用时间缺证时为空。',
  判断规则='区间左闭右开。接收轴按表类、CIK、期末和表单族查最后一次接收事件，精确同秒并列全部保留。正式已知区间另验。',
  核验依据='按真实来源成员和序号核对。相同 CIK 仅定位该主体名下申报，不自动赋予任何证券、法律或会计主体 ID。',
  容差='主键、原始日期、UTC 时刻零容差。不得以固定时差或天数估算。',
  异常分类='无期间、时钟冲突、接收早晚、同号多主体、重复、同秒、仅修订和缺到达证据分开标记。',
  修复方法='对照真实申报头、附表、公开发布时间、版本沿革及供应商投递。缺证不替代。',
  修复边界='不以 /A 自动覆盖原件。新增持仓、重述及类型不详分别标明。冲突保留两套时点。',
  关联影响='B03、B04、B06、Q10–Q17、Q20、Q22。仅用于数据核验。',
  独立验收='逐键与原索引全量双向差集，另以不同算法重查每份的时间区间、截止日与修订边界。',
  失败恢复='按类别独立保存，完成前写入外盘临时目录，变更输入不得复用旧回执。',
  完成条件='所有索引行均有原件位置，已知时间与接收线索分离。缺少可用时间及独立证据不得放行。',
  持续维护='输入版本、时区规则和身份映射变化另存新版本。')

def inputs(db):
    guard(OUT,8<<30)
    issuer=FISC/'申报汇总.json'
    items=read(issuer)
    cfg=read(FISC/'范围.json')
    check(items['rule']==sha(FISC/'范围.json') and cfg['plan']==sha(PLAN) and
          cfg['raw']==verify_issuer() and cfg['summary']==sha(SUP/'新包/汇总.json'),'fiscal scope')
    raw=read(RECEIPT)
    paths=[]
    for k,h in items['parts'].items():
        file=FISC/k/'定期申报.parquet'
        ref=file.parent/'回读.json'
        check(sha(ref)==h and read(ref)['file']==sha(file) and read(ref)['binding']==items['rule'],'fiscal file')
        paths.append(str(file))
    db.read_parquet(paths,hive_partitioning=False).create_view('fiscal')
    managers=MANAGERS/'规则与范围.json'
    m=read(managers)
    check(m['plan']==sha(PLAN) and m['scope']==filings(db),'manager inputs')
    path=CHRON/'全索引/登记时序.parquet'
    ref=read(path.parent/'回读.json')
    check(ref['rule']==sha(CHRON/'规则.json') and sha(path)==ref['file'] and
          read(CHRON/'规则.json')['source']==sha(managers),'manager dates')
    db.read_parquet(str(path),hive_partitioning=False).create_view('manager')
    for a,b in [('manager','sec'),('sec','manager')]:
        cols='cik,accessionNumber,member,ordinal,form,reportDate,filingDate,acceptanceDateTime,origin'
        check(not db.sql(f'select {cols} from {a} except all select {cols} from {b} limit 1').fetchall(),'manager clocks')
    db.execute('create temp table inputs(family varchar,origin varchar,who varchar,source_version varchar,download_clock varchar)')
    rows=[('FISCAL','ARCHIVE','',raw['digest'],raw['at']),
          ('MANAGER','ARCHIVE','',read(MANAGERS/'规则与范围.json')['scope']['archive'],m['scope']['archive_as_of'])]
    for cik,x in m['scope']['extra'].items():
        p=EXTRA/('CIK'+cik+'.json.meta')
        check(sha(p)==x['reference'] and read(p)['sha256']==x['digest'],'extra dates')
        rows.append(('MANAGER','SUPPLEMENT',cik,x['digest'],read(p)['at']))
    for row in rows:
        utc(row[-1])
    db.executemany('insert into inputs values (?,?,?,?,?)',rows)
    table=CLOCK/'隔离/接收时点冲突.parquet'
    ledger=CLOCK/'时点核验.json'
    link=table.parent/'回读.json'
    check(read(ledger)['table']==sha(link) and read(link)['table']==sha(table) and
          read(link)['rule']==read(ledger)['rule']==sha(CLOCK/'范围.json'),'clock exclusion')
    db.read_parquet(str(table),hive_partitioning=False).create_view('disputes')
    inv=BULK/'原表总清单.json'
    packages=read(inv)
    check(packages['policy']==sha(BULK/'规则与范围.json') and read(BULK/'规则与范围.json')['plan']==sha(PLAN),'bulk policy')
    reports=[]
    for k,h in packages['files'].items():
        f=BULK/k/'报告.parquet'
        q=f.parent/'原表回读.json'
        check(sha(q)==h and read(q)['policy']==packages['policy'] and read(q)['reports']['sha256']==sha(f),'SEC 13F')
        reports.append(str(f))
    db.read_parquet(reports,hive_partitioning=False).create_view('bulk')
    db.execute("""create temp table types as select cik,accession_number,report_day,submissiontype,
              count(*) peers,case when count(*)=1 then max(nullif(amendmenttype,'')) end amendment
              from bulk group by all""")
    files=[issuer,managers,path.parent/'回读.json',ledger,link,inv,RECEIPT]
    return dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,
        inputs={str(p):sha(p) for p in files},expected=dict(FISCAL=items['counts']['selected'],MANAGER=m['scope']['total']),
        generations=[list(row) for row in rows])

def project(db,kind):
    source="select *,'ARCHIVE' origin from fiscal" if kind=='FISCAL' else 'select * from manager'
    db.execute(f"""create or replace temp table raw_events as
        select i.family,s.cik,s.member,s.ordinal,s.accessionNumber accession,s.form,
            s.reportDate report_raw,try_cast(s.reportDate as date) valid_from,s.filingDate filed,
            s.acceptanceDateTime raw_time,try_cast(s.acceptanceDateTime as timestamptz) received_from,
            i.source_version,i.download_clock,i.download_clock::timestamptz downloaded_at,
            regexp_replace(s.form,'/A$','') base_form,ends_with(s.form,'/A') amended,
            count(*) over(partition by s.cik,s.accessionNumber) repeats,
            count(distinct s.cik) over(partition by s.accessionNumber) subjects
        from ({source}) s join inputs i on i.family='{kind}' and i.origin=s.origin
          and i.who=if(s.origin='SUPPLEMENT',s.cik,'')""")
    check(not db.sql("""select 1 from raw_events where received_from is null or not ends_with(raw_time,'Z')
        or try_cast(filed as date) is null or downloaded_at is null or accession is null or source_version is null
        limit 1""").fetchall(),'clock or provenance')
    db.execute("""create or replace temp table timeline as
        with seq as (select *,valid_from+1 valid_to,
            min(received_from) over (partition by cik,valid_from,base_form order by received_from
                    range between current row and unbounded following exclude group) next_stamp,
            count(*) over (partition by cik,valid_from,base_form,received_from) tied,
            countif(not amended) over (partition by cik,valid_from,base_form order by received_from
                    range between unbounded preceding and current row exclude group) previous_bases
            from raw_events)
        select s.* exclude(next_stamp),case when valid_from is not null then next_stamp end received_to,
            case when valid_from is not null and amended then previous_bases=0 end amendment_without_prior,
            d.stamp_old disputed_old,d.stamp_new disputed_new,d.accession is not null clock_conflict,
            s.received_from at time zone 'America/New_York' received_ny,
            (s.received_from at time zone 'America/New_York')::date>filed::date late_day,
            s.valid_from>filed::date period_after_filed, s.received_from>downloaded_at late_archive,
            b.amendment,b.peers,
            null::varchar security_id,null::varchar company_id,null::varchar accounting_entity_id,
            null::timestamptz announced_at,null::timestamptz public_at,null::timestamptz vendor_at,
            null::timestamptz revised_at,null::timestamptz known_from,null::timestamptz known_to,
            false eligible,'D' as availability_quality
        from seq s left join disputes d on s.cik=d.cik and s.accession=d.accession
        left join types b on s.family='MANAGER' and s.cik=b.cik and s.accession=b.accession_number
          and s.valid_from=b.report_day and s.form=b.submissiontype""")

def run():
    with connect() as db:
        db.execute("set timezone='UTC'")
        cfg=inputs(db)
        OUT.mkdir(exist_ok=True,parents=True)
        binding=save_new(OUT/'范围.json',cfg)
        reports={}
        for kind,n in cfg['expected'].items():
            folder=OUT/kind
            if not folder.exists():
                project(db,kind)
                with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                    p=Path(tmp)/'时序.parquet'
                    db.execute('copy timeline to ? (format parquet,compression zstd)',[str(p)])
                    db.read_parquet(str(p),hive_partitioning=False).create_view('restored',replace=True)
                    for a,b in [('restored','timeline'),('timeline','restored')]:
                        check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'file replay')
                    row=db.sql("""select count(*),count(distinct (member,ordinal)),countif(valid_from is null),
                        countif(repeats>1),countif(subjects>1),countif(tied>1),countif(clock_conflict),countif(late_day),
                        countif(period_after_filed),countif(late_archive),countif(amended),countif(amendment_without_prior),
                        countif(amendment='RESTATEMENT'),countif(amendment='NEW HOLDINGS'),countif(received_to is not null),
                        countif(known_from is not null or eligible or received_to<=received_from) from restored""").fetchall()[0]
                    check(row[0]==row[1]==n and row[-1]==0,'event coverage '+str(row))
                    stats=dict(zip('rows positions missing_period repeated shared ties conflict late_day period_after_filed late_archive amended no_prior restatements additions next_stamp leaked'.split(),row,strict=True))
                    save_new(p.parent/'回读.json',dict(binding=binding,part=kind,stats=stats,digest=sha(p)))
                    p.parent.rename(folder)
            link=folder/'回读.json'
            doc=read(link)
            check(doc['binding']==binding and doc['part']==kind and doc['digest']==sha(folder/'时序.parquet')
                  and doc['stats']['rows']==n,'partition receipt')
            print(kind,doc['stats'],flush=True)
            reports[kind]=sha(link)
        check(sha(SCRIPT)==cfg['program'],'script')
        print(save_new(OUT/'全量时序.json',dict(binding=binding,parts=reports,eligible=False)))

if __name__=='__main__':
    with external_output_lock(M/'双时间申报.lock'):
        run()
