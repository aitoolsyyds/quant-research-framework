"""Trace every later amendment, using exact issuer+accession, not accession alone."""
from pathlib import Path
import os,tempfile
from center import M,V,check,guard,read,sha,external_output_lock
from governance import PLAN,WORK,RULE
from normalize import connect
from evidence import save_new
from filing_amendment_facts import SCOPE as PKG,POLICY as BASE
from filing_amendment_facts import OUT as FACTS,REPORT as RAW,TAGS
from filing_flow_delta import DATA as DELTA,PROOF as REPLAY
from filing_amendment_panel import OUT as PANEL,REPORT,GRID,CLOCK,FREEZE
from filing_amendment_usage import SCOPE as USAGE,PROOF

SCRIPT=Path(__file__)
OUT=WORK/'修订链与原始金额'/sha(SCRIPT)[:16]
BOUND=OUT/'依据.json'
PAIRS=OUT/'逐项链.parquet'
REPORT_OUT=OUT/'全量对照.json'
POLICY=dict(BASE,目标='核对所有已定位修订与后续申报的原始季度、年度输入。逐项区分原报、锚点后同期间修订和供应商最新版本。',
 范围='全部 875356 个季度及年度键的 2626068 处，复用旧版定位和补充层。所有 84914 个键与晚报组合，每组取三个字段。无可比语境也保留记录。',
 判断规则='同一申报可能涉及两个主体，须按 CIK、申报号、报送日、表单、币种、起止日、命名空间和标签同时精确定位。仅限既有十个标签。跨期或缺语境不判相等。仅直接唯一同口径事实作数值比较。多位置和异值单列，数值相同不代表正式放行。',
 输出='逐字段保留全部晚报的日期、金额及位置，历史引用另表回查。原始未定位及原报无直接值分开计数。',独立验收='从公司事实 ZIP 和报送原件独立复核引用样本。全体修订对照还须回到原件与供应商披露历史，不直接授予研究资格。')
def freeze():
    guard(OUT,10<<30);cfg=read(FREEZE);r=read(RAW)
    check(sha(RAW)=='12277b1c9ad78df02dba38b15aa41163b7fb6e9244130626d5cf045f085fe649' and sha(PKG)==r['binding']
      and read(PKG)['usage']==sha(USAGE) and read(USAGE)['source']==sha(PROOF) and read(USAGE)['plan']==sha(PLAN)
      and sha(PROOF)=='fa71d54053a2ad44e292f301d69acf2766b5acddf9194fd39add6797b9512a03' and sha(REPORT)==read(PROOF)['source']
      and sha(FREEZE)==read(REPORT)['binding'] and sha(GRID)==cfg['grid'] and sha(CLOCK)==cfg['clock']
      and sha(REPLAY)=='1c19bb7270df3acbe90b261ca6c400ee14dc9ceba6b0b0dc7f5514d58fcaaa82'
      and read(REPLAY)['data']==sha(DELTA) and TAGS==read(PKG)['base'],'绑定')
    panel={str(PANEL/(y+'.parquet')):v['file'] for y,v in read(REPORT)['parts'].items()}
    refs={str(FACTS/('%02d'%v['part'])/'金额.parquet'):v['file'] for v in r['parts']}
    grid=read(GRID)['files']
    check(all(sha(Path(f))==h for f,h in (panel|refs|grid).items()),'前件')
    return dict(program=sha(SCRIPT),policy=POLICY,snapshot=V,version=RULE,plan=sha(PLAN),usage=sha(USAGE),
      sources={str(f):sha(f) for f in (REPORT,PROOF,RAW,REPLAY,DELTA,CLOCK,GRID,PKG)},panel=panel,refs=refs,grid=grid,eligible=False)
def run():
    cfg=freeze();OUT.mkdir(exist_ok=True,parents=True);key=save_new(BOUND,cfg)
    with connect() as db:
        for name,files in [('p',list(cfg['panel'])),('g',list(cfg['grid'])),('f',list(cfg['refs'])),('d',str(DELTA)),('t',str(CLOCK))]:
            db.read_parquet(files,hive_partitioning=False).create_view(name)
        q=db.execute
        q("""create temp table orig as select g.ticker,g.dimension,g.date,g.reportperiod,g.item,g.security_id,g.cik,g.acc,
            g.original_form,g.currency,g.ar,g.mr,coalesce(d.status,g.status) status0,coalesce(d.tag,g.tag) tag,
            coalesce(d.ns,g.ns) ns,coalesce(d.begin_day,g.begin_day) begin_day,coalesce(d.pos,g.pos) pos,
            coalesce(d.raw_value,g.raw_value) raw_value from g left join d using(ticker,dimension,date,reportperiod,item)""")
        baseline=dict(q('select status0,count(*) from orig group by all').fetchall())
        check(baseline==read(REPLAY)['after'] and sum(baseline.values())==2626068,'旧范围')
        q("""create temp table stock as select distinct cik,accession,form,report_raw,base_form,filed,raw_time
            from t where amended""")
        q("""create temp table chain as select p.ticker,p.dimension,p.date,p.reportperiod,p.acc,p.security_id,p.cik,p.raw_time,
           p.amended,p.clock_risk,p.read_count,s.accession revised,s.form,s.filed,s.raw_time stamp,
           row_number() over(partition by ticker,dimension,date,reportperiod order by s.raw_time,s.accession) step_no,
           count(*) over(partition by ticker,dimension,date,reportperiod,s.raw_time) concurrent_n
           from p join stock s on p.cik=s.cik and p.base_form=s.base_form and p.reportperiod=s.report_raw
           and p.raw_time<s.raw_time where p.later>0""")
        check(q("""select count(*),count(distinct (ticker,dimension,date,reportperiod)),count(distinct (cik,revised)),
         count(distinct revised),countif(stamp<=raw_time) from chain""").fetchall()==[(84914,73416,52704,52703,0)],'时序')
        check(not q("""select * from (select ticker,dimension,date,reportperiod,later from p where later>0
            except all select ticker,dimension,date,reportperiod,count(*) from chain group by all) limit 1""").fetchall(),'键无遗漏')
        q("create temp table tags(field_name varchar, tag varchar)")
        db.executemany('insert into tags values (?,?)',[(a,t) for a,b in TAGS.items() for t in b])
        q("""create temp table facts as select f.*,field_name,raw_value::decimal(38,8) amt
             from f join tags using(tag) where cik is not null and start_day is not null""")
        check(not q("""select 1 from orig x left join facts y on x.cik=y.cik and x.acc=y.acc and x.item=y.field_name
          and x.ns=y.ns and x.tag=y.tag and x.currency=y.unit and x.pos=y.pos and x.begin_day=y.start_day
          and x.reportperiod=y.end_day and x.original_form=y.form and x.date=y.filed
          where x.raw_value is not null and (y.amt is null or x.raw_value::decimal(38,8)<>y.amt) limit 1""").fetchall(),'所有已定位原值')
        q("""create temp table req as select row_number() over(order by ticker,dimension,date,reportperiod,item,step_no) rid,
          a.*,o.item,o.currency,o.ar,o.mr,o.status0,o.begin_day,o.ns,o.tag,o.pos,o.raw_value
          from chain a join orig o using(ticker,dimension,date,reportperiod,acc,cik,security_id)""")
        q("""create temp table pair_data as with candidates as (
          select r.rid,f.pos,f.raw_value,f.amt,f.start_day=r.begin_day and f.unit=r.currency
              and f.tag=r.tag and f.ns=r.ns and f.filed=r.filed and f.form=r.form exact_context
          from req r join facts f on r.cik=f.cik and r.revised=f.acc and r.reportperiod=f.end_day and r.item=f.field_name
          ), grouped as (select rid,count(*) n_end,countif(exact_context) n_exact,
          count(distinct amt) filter(where exact_context) n_values,
          first(pos) filter(where exact_context) candidate_pos,first(raw_value) filter(where exact_context) candidate from candidates group by rid),
          joined as (select req.*,coalesce(n_end,0) n_end,coalesce(n_exact,0)::int n_exact,coalesce(n_values,0) n_values,
          if(n_exact=1,candidate_pos,null) new_pos,if(n_exact=1,candidate,null) new_value from req left join grouped using(rid))
          select *,case when raw_value is null then 'ANCHOR_NOT_SINGLE'
            when n_end=0 then 'NO_SAME_END' when n_exact=0 then 'OTHER_CONTEXT'
            when n_exact>1 and n_values>1 then 'CONFLICT' when n_exact>1 then 'DUPLICATE'
            when raw_value::decimal(38,8)=new_value::decimal(38,8) then 'SAME' else 'CHANGED' end comparison,
            new_value::decimal(38,8)=ar matches_ar,new_value::decimal(38,8)=mr matches_mr,false eligible from joined""")
        if not PAIRS.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                dst=Path(tmp)/PAIRS.name
                q('copy (from pair_data order by rid) to ? (format parquet,compression zstd)',[str(dst)]).fetchall()
                os.rename(dst,PAIRS)
        db.read_parquet(str(PAIRS)).create_view('result')
        for a,b in [('pair_data','result'),('result','pair_data')]:
            check(not q(f'from {a} except all from {b} limit 1').fetchall(),'回读')
        check(q("""select count(*),count(distinct (ticker,dimension,date,reportperiod,item,revised)),
         countif(eligible),countif((n_exact=1)<>(new_value is not null)) from result""").fetchall()==[(254742,254742,0,0)],'对照完整')
        counts=dict(q('select comparison,count(*) from result group by all').fetchall())
        stats=q("""select count(distinct (ticker,dimension,date,reportperiod,item)),count(distinct (ticker,dimension,date,reportperiod)),
           countif(matches_ar),countif(matches_mr),countif(not matches_ar and not matches_mr),countif(clock_risk)
           from result where comparison='CHANGED'""").fetchall()[0]
        result=dict(binding=key,baseline=baseline,counts=counts,changed=dict(zip(['fields','keys','ar','mr','other','clock'],stats)),
             source=sha(PAIRS),eligible=False,applied=0)
        print(save_new(REPORT_OUT,result),counts,stats);check(read(REPORT_OUT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
