"""Freeze the entire amount difference set and obtain source filings for signed/scale pairs."""
import argparse,time
from pathlib import Path
from collections import Counter
from center import M,V,guard,read,sha,check,external_output_lock,now
from governance import WORK,PLAN,RULE
from normalize import connect
from filing_flow_delta import PROOF,DATA,REPORT,EXTRA,FIRST,FREEZE,POLICY as BASE
from filing_shift_sources import PACKAGE,RECEIPT,path,locate,acquire,accepted,SCRIPT as FETCH
from filing_versions_used import ROWS,REPORT as INPUT
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'金额方向与数量级原报'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
ALL=OUT/'全部.json'
POLICY=dict(BASE,目标='固定全部原始季度、年度的单候选金额差异。优先核对反号和千倍、百万倍线索。倍数不能单独判断哪个来源有误。',
 范围='原报唯一可比但原值不一致的全部 28153 处。反号与量级 315 处按申报号取 218 件。全部口径差异均需再验证。',
 输入='37 个原始对照分区和 7z.12 增量、原历史试算使用键、SEC 提交索引、申报原件。',
 判断规则='原始值与候选数均按十进制扩大精度再运算，禁止四舍五入后按比例替换。保持原始披露版本和实际期末。',
 失败恢复='无参数仅回读，限制新增原件数，已通过的原件复用。失败、限流、截断先记录并停取，按原因核查。不同用途的局部取件回执不得视为全部完成。',
 独立验收='按原始分区重建差异清单，核对原文、申报号、期间、表单、接收时间、金额含义及列示单位。')
def prepare(db):
    base=read(REPORT);proof=read(PROOF)
    check(sha(PROOF)=='1c19bb7270df3acbe90b261ca6c400ee14dc9ceba6b0b0dc7f5514d58fcaaa82' and
      sha(DATA)==proof['data'] and sha(REPORT)==proof['base'] and sha(FIRST)==proof['first'] and sha(EXTRA)==proof['extra'] and
      sha(FREEZE)==base['source'] and sha(PLAN)==proof['plan'] and all(sha(Path(p))==h for p,h in base['files'].items()),'覆盖绑定')
    check(sha(INPUT)=='af7d81f5ebaa3f500786394c3331a94e05a26e768efe04ae2bfae059e15ca1f3' and sha(ROWS)==read(INPUT)['rows'],'历史输入')
    db.read_parquet(list(base['files']),hive_partitioning=False).create_view('w')
    db.read_parquet(str(DATA)).create_view('d')
    db.read_parquet(str(ROWS)).create_view('u')
    q=db.execute
    q("""create temp table cases as select *,raw_value::decimal(38,8) amount from
          (select w.*,false added from w where status in ('MR_ONLY','OTHER') union all by name
           select w.* exclude(at_end,on_form,in_window,n,n_values,begin_day,tag,ns,pos,raw_value,status),
             d.* exclude(ticker,dimension,date,reportperiod,item),true added
           from w join d using(ticker,dimension,date,reportperiod,item) where d.status in ('MR_ONLY','OTHER') and w.status='NO_LOCATOR')""")
    q("""create temp view gaps as select *,case when ar=-amount then 'SIGN'
           when abs(ar::hugeint)*1000=abs(amount) then 'SEC_1K'
           when abs(amount)*1000=abs(ar) then 'AR_1K'
           when abs(ar::hugeint)*1000000=abs(amount) then 'SEC_1M'
           when abs(amount)*1000000=abs(ar) then 'AR_1M' end priority
           from cases""")
    check(q("""select count(*),count(distinct(ticker,dimension,date,reportperiod,item)),countif(status='MR_ONLY'),countif(added),
      countif(priority is not null),countif(priority='SIGN'),count(distinct acc),countif(n<>1 or ar=amount)
      from gaps""").fetchall()[0]==(28153,28153,1356,700,315,120,24281,0),'差异范围')
def freeze():
    guard(OUT,8<<30)
    check(sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','提交索引')
    with connect() as db:
        prepare(db)
        cur=db.execute("""select * exclude(amount) from gaps where priority is not null order by cik,acc,ticker,dimension,date,reportperiod,item""")
        cols=[col[0] for col in cur.description]
        items=[dict(zip(cols,t,strict=True)) for t in cur.fetchall()]
    tasks,missing=locate([dict(cik=r['cik'],possible_id=r['acc']) for r in items])
    check(not missing and len(tasks)==218 and all((tasks[r['acc']]['cik'],tasks[r['acc']]['form'],tasks[r['acc']]['filingDate'])==
       (r['cik'],r['original_form'],r['date']) for r in items),'原件索引')
    order=sorted(tasks,key=lambda k:(tasks[k]['size'],k))
    return dict(program=sha(SCRIPT),downloader=sha(FETCH),snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,source=sha(PROOF),
        history=sha(INPUT),archive=sha(PACKAGE),receipt=sha(RECEIPT),rows=items,tasks=tasks,order=order,eligible=False)
def run(limit):
    doc=freeze();OUT.mkdir(parents=True,exist_ok=True)
    binding=save_new(SCOPE,doc)
    if limit:check(not list(OUT.glob('失败-*.json')),'先核实失败')
    files={};new=0
    for k in doc['order']:
        t=doc['tasks'][k];f=path(t)
        if not f.exists():
            if new>=limit:continue
            try:
                guard(f,6<<30)
                acquire(t,binding);new+=1
            except Exception as e:
                save_new(OUT/('失败-'+str(time.time_ns())+'.json'),dict(at=now(),key=k,binding=binding,
                  reason=type(e).__name__,code=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After'),message=str(e)[:120]))
                raise
        ref=accepted(t);check(ref['same_length'],'文件长度')
        files[k]=ref
        if len(files)%10==0:print(len(files),new,flush=True)
    if len(files)==len(doc['tasks']):
        result=dict(program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),binding=binding,files=files,eligible=False)
        print(save_new(ALL,result));check(read(ALL)==result,'回读')
    print(binding,len(files),new,Counter(r['priority'] for r in doc['rows']),flush=True)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit;check(0<=n<=218,'取件数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
