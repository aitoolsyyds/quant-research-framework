"""Map original quarterly and annual inputs to every same-form sibling without backdating revisions."""
from pathlib import Path
import csv,os,tempfile
from center import M,V,check,read,guard,sha,external_output_lock
from governance import WORK,RULE,PLAN,QUEUE
from evidence import save_new
from normalize import connect
from filing_time import OUT as TIMES
from filing_flow_scan import REPORT as GRID,FREEZE as SOURCE
from filing_flow_links import USES
from filing_statement_siblings import POLICY as BASE,SCOPE
SCRIPT=Path(__file__)
OUT=WORK/'原始财报申报版本覆盖'/sha(SCRIPT)[:16]
CLOCK=TIMES/'FISCAL/时序.parquet'
FREEZE=OUT/'范围.json'
REPORT=OUT/'汇总.json'
POLICY=dict(BASE,目标='对全部 ARQ、ARY 原始键识别其关联的同主体、同表单族、同实际报告期版本，并对照历史用量。检测原始键未标修订但出现后报的范围。',
 范围='全 37 分区的季度、年度键，SEC 历史时序全部定期披露。ART 和三种 MR 另核。既有使用表仅为指定财务三项的实际旧引用。',
 业务边界='申报接收早晚不等于当时可用。未定位的原始键不分配版本，位置重复不重复计数，保留所有时间冲突。申报修订不表示财务数字发生变化，不覆盖原始日期。',
 输入='Q13 任务、财务分区、三项定位、旧引用、同版 SEC 定期报送清单与 29 件多版本样本。',
 输出='按原始分区保存完整键、申报、候选版本数、前后修订、同日与同刻、跨版时钟风险、引用数。以 CIK、真实期末与表单族回查时序原始完整集合。',
 判断规则='同号跨分卷先检查期间、时刻、表单一致才合并计数。对映射键精确查申报字段，按真实接收时间计严格先后。成功关联且前后窗口为空时计零，未关联保持空值。同日不等同同时。保留无原报、重复、主体及时钟歧义。',
 独立验收='按完整原始 ZIP 和 SEC 定期清单中的成员位置重建原始键、版本和接收次序，与输出双向核对。覆盖未定位、首报后修订、多修订、重复成员和主体风险。',
 修复方法='回读申报头、修订说明和受影响具体字段，发布前独立验收。',完成条件='所有分区原始年度及季度记录唯一、覆盖相等、版本计数和引用无遗漏。此项不授予 Q13 整体通过。')
def freeze():
    guard(OUT,4<<30)
    check(sha(GRID)=='27f8d89a17e1cbfc6b1e64712f3218ffdcdc1a2a5070a4d1c267180cf41f5521'
      and sha(USES)=='367e22263c713c2ed2f9566801a28e3426995c5b174e0e8199a7bcc70df86107'
      and sha(CLOCK)==read(CLOCK.parent/'回读.json')['digest']=='d0c0b52b9ec1e49060a96ce0f1ba4c7f2ad6913c6b3067362620eb5794bfbdcf'
      and sha(SCOPE)=='1196622796a1e0eeb0910f9fe916ec5b691baabc1ad5aef407139e9119042c67','依据')
    g=read(GRID);check(sha(SOURCE)==g['source'] and g['plan']==sha(PLAN) and sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'版本')
    with QUEUE.open(encoding='utf-8-sig') as f:jobs=[r for r in csv.DictReader(f) if r['parent']=='Q13']
    raw={r['input']:r['expected_sha256'] for r in jobs}
    check(len(jobs)==len(raw)==len(g['files'])==37 and raw==read(SOURCE)['raw'] and
          all(sha(Path(p))==h for item in (raw,g['files']) for p,h in item.items()),'分区')
    return dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,queue=sha(QUEUE),jobs=jobs,
        scope=sha(SCOPE),grid=sha(GRID),clock=sha(CLOCK),usage=sha(USES),input=sha(SOURCE),eligible=False)
def prepare(db):
    db.read_parquet(str(CLOCK)).create_view('s')
    db.read_parquet(str(USES)).create_view('u')
    q=db.execute
    q("""create temp table events as select cik,accession,base_form,form,report_raw,filed,raw_time,amended,received_from,
         bool_or(clock_conflict) conflict,count(*) locations from s group by all""")
    check(q('select count(*),sum(locations),count(distinct (cik,accession)) from events').fetchall()[0]==(1036468,1036471,1036468),'重复位置')
    q("""create temp table tagged as select *,
         count(*) over w versions, countif(amended) over w revisions, countif(not amended) over w bases,
         coalesce(countif(amended) over (partition by cik,report_raw,base_form order by received_from
          range between current row and unbounded following exclude group),0) later,
         coalesce(countif(not amended) over (partition by cik,report_raw,base_form order by received_from
          range between unbounded preceding and current row exclude group),0) earlier_base,
         count(*) over(partition by cik,report_raw,base_form,received_from) simultaneous,
         count(*) over(partition by cik,report_raw,base_form,filed) same_day,
         bool_or(conflict) over w clock_risk
         from events where nullif(report_raw,'') is not null window w as (partition by cik,report_raw,base_form)""")
    q("""create temp table refs as select ticker,dimension,date,reportperiod,count(*) reads,
       min(observation_date) first_use,max(observation_date) last_use from u group by all""")
def process(db,g,p,task):
    year=Path(task['input']).parent.name.split('=')[1];q=db.execute
    db.read_parquet(g,hive_partitioning=False).create_view('grid',replace=True)
    db.read_parquet(task['input'],hive_partitioning=False).create_view('raw',replace=True)
    q("""create or replace temp table pairs as select ticker,dimension,date,reportperiod,security_id,cik,acc,original_form,link_state,
        count(distinct item) items,count(*) nr from grid group by all""")
    check(not q("select 1 from pairs where items<>3 or nr<>3 limit 1").fetchall(),'三项关联')
    q("""create or replace temp table details as select r.* exclude(items,nr),t.base_form,t.raw_time,t.amended,t.locations,
          t.versions,t.revisions,t.bases,t.later,t.earlier_base,t.same_day,t.simultaneous,t.clock_risk,
          coalesce(u.reads,0) read_count,u.first_use,u.last_use, false eligible
          from pairs r left join tagged t on r.cik=t.cik and r.acc=t.accession and r.original_form=t.form
            and r.date=t.filed and r.reportperiod=t.report_raw
          left join refs u using(ticker,dimension,date,reportperiod)""")
    check(not q("""select 1 from details where (acc is null)<>(locations is null) or eligible limit 1""").fetchall(),'定位')
    a="select ticker,dimension,date,reportperiod from raw where dimension in ('ARQ','ARY')"
    b="select ticker,dimension,date,reportperiod from details"
    for l,r in ((a,b),(b,a)):check(not q(l+' except all '+r+' limit 1').fetchall(),'完整键')
    p.parent.mkdir(exist_ok=True,parents=True)
    if not p.exists():
        with tempfile.TemporaryDirectory(dir=p.parent) as tmp:
            f=Path(tmp)/p.name
            q("copy (select * from details order by ticker,dimension,date,reportperiod) to ? (format parquet, compression zstd)",[str(f)]).fetchall()
            os.rename(f,p)
    db.read_parquet(str(p)).create_view('again',replace=True)
    for l,r in [('details','again'),('again','details')]:
        check(not q(f'from {l} except all from {r} limit 1').fetchall(),'分区复验')
    cur=q("""select count(*) n,countif(dimension='ARQ') quarter_rows,countif(acc is null) unlinked,
      countif(versions>1) multiple,countif(later>0) later_amendment,countif(later>0 and not amended) later_from_base,
      countif(amended) amended,countif(amended and earlier_base=0) no_earlier_base,countif(same_day>1) same_day,
      countif(simultaneous>1) simultaneous,countif(locations>1) repeated,countif(clock_risk) clock_risk,
      sum(read_count) total_uses,sum(if(later>0,read_count,0)) exposed_uses,countif(later>0 and read_count>0) exposed_keys from details""")
    return dict(task=task['id'],year=year,file=sha(p),counts={c[0]:v or 0 for c,v in zip(cur.description,cur.fetchall()[0])})
def run():
    config=freeze();OUT.mkdir(exist_ok=True,parents=True);key=save_new(FREEZE,config)
    parts={};grid={Path(p).parent.name:p for p in read(GRID)['files']}
    with connect() as db:
        prepare(db)
        for t in config['jobs']:
            y=Path(t['input']).parent.name.split('=')[1]
            parts[y]=process(db,grid[y],OUT/(y+'.parquet'),t)
            if len(parts)%10==0:print(len(parts),flush=True)
    stats={k:sum(v['counts'][k] for v in parts.values()) for k in parts[y]['counts']}
    check((stats['n'],stats['quarter_rows'],stats['total_uses'])==(875356,688002,30200),'总数')
    final=dict(version=RULE,snapshot=V,plan=sha(PLAN),binding=key,parts=parts,stats=stats,eligible=False)
    print(save_new(REPORT,final),stats);check(read(REPORT)==final,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
