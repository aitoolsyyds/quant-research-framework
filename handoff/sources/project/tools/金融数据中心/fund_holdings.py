"""Map registration observations to all holding quarters without treating annual presence as continuity."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,guard,check,sha,read,external_output_lock,V
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from holding_identity import OUT as ID,PRIOR
from fund_series_index import OUT as IDX,YEARS
from fund_series_readback import PROOF,FINAL as DIR,config,OUT as REPLAY,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'持仓基金登记对照'/sha(SCRIPT)[:16]/REPLAY.parent.name
BATCH=OUT/'历史季度'
REPORT=BATCH/'覆盖.json'
KEYS=WORK/'主键与引用/e131b94fec18b561/主键回读.json'
POLICY=dict(BASE,目标='查清全期证券主档未匹配中有多少能得到基金登记线索，同时保留已匹配的所有持仓作对照。',
 范围='全部 D010 持仓与 D011 证券汇总、八种证券类别、54 个报告期。登记名录按季度向前查最近一期，另作后一份名录对照。',
 业务边界='登记不保证交易资格或同一证券。证券主档、基金登记、持仓大类分别展示。不得把事后名录写回历史，或沿用更早已消失的代码。',
 输入='逐年度 SEC CSV、XML 原始序号及字段映射、D010/D011 按季度和类别合计、D002 缺码清单。',
 判断规则='必须早于季度末且两份名录均有日期。日期不同取较晚者，日期未知只能作为静态核查。当期代码大小写精确、CIK/系列/份额均唯一。缺一格式、对侧冲突或多解分开。后一份仅用于回顾，不参与当期字段。',
 容差='不做名称猜配或证券类别替代。同日按未知先后处理。',
 核验依据='以年度两种原件定位、机构与系列份额编号、全部原始主键与合计为准。登记只反映目录标注的观察，不推断首次可知时刻。',
 输出='全期按季度、代码及类别的状态和年度序号，独立保存后一份名录差异，全部受限。',
 独立验收='从 D011 和证券主档 ZIP 逐类重算，与程序重算分母和年度原件进行逐键核对。验证无代码丢弃和未来证据回流。')
def inputs():
    check(sha(PROOF)=='1a99366bc938f3b106cc5fd58e90e774089201ee82c721bc018feb99bfdde3ac'
         and sha(DIR/'映射.csv')==read(PROOF)['layout'] and sha(REPLAY/'规则.json')==read(PROOF)['binding']
         and config()==read(REPLAY/'规则.json'),'基金登记来源')
    header=ID/'身份核对.json'
    check(sha(header)=='29e92f966543ed8e89d4d3298b225511aae42a9f6fe490c1db2331ffa5d42e45'
          and sha(KEYS)==PRIOR and sha(PLAN)==read(header)['plan'],'持仓范围')
    paths={}
    for year,h in read(header)['years'].items():
        f=ID/year/'统计.json'
        p=f.parent/'身份.parquet'
        check(sha(f)==h and sha(p)==read(f)['sha256'],'持仓身份 '+year)
        paths[str(p)]=read(f)['sha256']
    dates=read(IDX/'来源.json')['days']
    jobs={}
    for year in YEARS:
        days=[dates[year+'.'+ext] for ext in ('csv','xml')]
        if all(days):jobs[year]=max(days)
    check(len(jobs)==14 and jobs['2021']=='2021-07-21','年度日期')
    return dict(script=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,proof=sha(PROOF),policy=POLICY,holdings=sha(header),
          keys=sha(KEYS),files=paths,by_year=jobs,eligible=False)
def calculate(db,cfg,folder):
    q=db.execute
    db.read_parquet(list(cfg['files']),hive_partitioning=False).create_view('all_positions')
    q('create temp table editions(yr varchar primary key,observed varchar)')
    db.executemany('insert into editions values (?,?)',sorted(cfg['by_year'].items()))
    q("""create temp table calendar as
         select date,max(observed) filter(where observed<date) cutoff,
          min(observed) filter(where observed>=date) following
         from (select distinct date from all_positions) cross join editions group by date""")
    check(q("select count(*),count(cutoff),countif(cutoff>=date or following<date) from calendar").fetchall()==[(54,54,0)],'季度与目录边界')
    q("create temp table overlay as select * from read_csv(?,header=true)",[str(DIR/'映射.csv')])
    q("""create temp table observations as
       select e.observed,e.yr,f.ordinal,f.cik,f.series_id,f.class_id,f.ticker,
         case when f.yr='2023' and o.xml_row is not null then o.xml_row else f.peer end xml_row,
         case when f.yr='2023' and o.xml_row is not null then 'LAYOUT_VERIFIED'
              when pair_state='SAME' then 'BOTH_FORMATS'
              when pair_state='NO_UNIQUE_PEER' then 'CSV_ONLY' else 'CONFLICT' end basis
       from (select *,regexp_extract(filename,'/([0-9]{4})/原序[.]parquet$',1) yr
             from read_parquet(?,filename=true,hive_partitioning=false) where fmt='CSV' and form_state='IDENTIFIER') f
       join editions e using(yr)
       left join overlay o on f.yr='2023' and o.csv_row=f.ordinal""",
       [[str(IDX/y/'原序.parquet') for y in cfg['by_year']]])
    check(q("select count(distinct yr),countif(yr='2023' and basis<>'LAYOUT_VERIFIED') from observations").fetchall()==[(14,0)],'年度覆盖')
    q("""create temp table anchor as
         select observed,ticker,count(*) choices,
         case when count(*)>1 then 'AMBIGUOUS' else min(basis) end basis,
         case when count(*)=1 then min(cik) end cik,
         case when count(*)=1 then min(series_id) end series_id,
         case when count(*)=1 then min(class_id) end class_id,
         case when count(*)=1 then min(ordinal) end csv_row,
         case when count(*)=1 then min(xml_row) end xml_row
         from observations group by 1,2""")
    q("""create temp table current_rows as
        select h.date,h.ticker,h.securitytype,h.n,h.permaticker is null as orphan,
         c.cutoff,coalesce(a.basis,'ABSENT') basis,coalesce(a.choices,0) choices,
         a.cik,a.series_id,a.class_id,a.csv_row,a.xml_row
        from all_positions h join calendar c using(date)
        left join anchor a on a.ticker=h.ticker and a.observed=c.cutoff""")
    q("""create temp table retrospective as
        select distinct h.date,h.ticker,c.following,b.basis later_basis,b.cik later_cik,b.series_id later_series,
           b.class_id later_class,
           case when c.following is null then 'NO_LATER_EDITION'
             when h.choices>1 or b.choices>1 then 'AMBIGUOUS'
             when h.choices=0 and b.choices is null then 'ABSENT_BOTH'
             when h.choices=0 then 'LATER_ONLY' when b.choices is null then 'PRIOR_ONLY'
             when (h.cik,h.series_id,h.class_id)=(b.cik,b.series_id,b.class_id) then 'SAME_IDS'
             else 'CHANGED_IDS' end comparison
        from current_rows h join calendar c using(date)
        left join anchor b on b.ticker=h.ticker and b.observed=c.following""")
    total=q("""select count(*),count(distinct (date,ticker,securitytype)),sum(n),count(distinct (date,ticker)),
          countif(orphan),sum(n) filter(where orphan),count(distinct ticker) filter(where orphan),
          count(distinct (date,ticker)) filter(where orphan) from current_rows""").fetchone()
    check(total==(1238684,1238684,83903949,684144,159198,451230,11255,157906),'持仓总量')
    check(q('select count(*),count(distinct (date,ticker)) from retrospective').fetchone()==(684144,684144),'回顾范围')
    def summary(statement):
        cur=q(statement);cols=[x[0] for x in cur.description]
        return [dict(zip(cols,r)) for r in cur.fetchall()]
    rows=summary("""select orphan,basis,count(*) groups_n,count(distinct ticker) tickers,sum(n) holdings,
               count(distinct (date,ticker)) securities,sum(n) filter(where securitytype='FND') fund_units
               from current_rows group by 1,2 order by 1,2""")
    overlap=summary("""select comparison,count(distinct (date,ticker)) securities,count(distinct ticker) tickers,sum(n) holdings
       from current_rows join retrospective using(date,ticker) where orphan and securitytype='FND'
        and basis in ('BOTH_FORMATS','LAYOUT_VERIFIED') group by 1 order by 1""")
    focus=summary("""select securitytype,count(distinct ticker) codes,sum(n) holdings,
          count(distinct ticker) filter(where basis in ('BOTH_FORMATS','LAYOUT_VERIFIED')) identified,
          sum(if(basis in ('BOTH_FORMATS','LAYOUT_VERIFIED'),n,0)) matched,
          sum(if(basis='CSV_ONLY',n,0)) single_format,sum(if(basis='AMBIGUOUS',n,0)) multiple,
          sum(if(basis='ABSENT',n,0)) absent
          from current_rows where orphan group by 1 order by 1""")
    for table,sort in [('current_rows','date,ticker,securitytype'),('retrospective','date,ticker'),('observations','observed,ticker,ordinal')]:
        f=folder/(table+'.parquet')
        q('copy (select * from '+table+' order by '+sort+') to ? (format parquet,compression zstd)',[str(f)])
        for a,b in ((table,'read_parquet(?)'),('read_parquet(?)',table)):
            check(not q('select 1 from (select * from '+a+' except all select * from '+b+') limit 1',[str(f)]).fetchall(),'双向回读')
    return dict(groups=total[0],details=total[2],summary=total[3],missing=total[5],absent_codes=total[6],basis=rows,focus=focus,adjacent=overlap)
def run():
    guard(OUT,5<<30)
    cfg=inputs()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'规则.json',cfg)
    if not BATCH.exists():
        with TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            folder=Path(tmp)
            stats=calculate(db,cfg,folder)
            save_new(folder/REPORT.name,dict(binding=mark,stats=stats,eligible=False,
                   files={f.name:sha(f) for f in folder.glob('*.parquet')}))
            folder.rename(BATCH)
    r=read(REPORT)
    check(r['binding']==mark and all(sha(BATCH/f)==h for f,h in r['files'].items()),'回读')
    print(REPORT,sha(REPORT),r['stats']['focus'],r['stats']['adjacent'])
if __name__=='__main__':
    with external_output_lock(M/'持仓登记对照.lock'):run()
