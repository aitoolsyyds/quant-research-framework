"""Trace all differing fields to actual legacy reads and same-period filing evidence."""
import os,tempfile,json,zipfile,csv,hashlib
from collections import defaultdict,Counter
from pathlib import Path
from decimal import Decimal
from concurrent.futures import ProcessPoolExecutor
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from filing_period_index import source
from filing_flow_sources import SCOPE as BOUND,prepare,POLICY as BASE,SCRIPT as UP
SCRIPT=Path(__file__)
OUT=WORK/'原报差额同期间取证'/sha(SCRIPT)[:16]
SCOPE=OUT/'冻结.json'
INDEX=OUT/'差异键.parquet'
USES=OUT/'历史引用.parquet'
REPORT=OUT/'总表.json'
COLS=['cik','ns','tag','currency','pos','begin_day','reportperiod','acc','pub','form','val']
POLICY=dict(BASE,目标='区分同一期间后续披露、同报表其他科目和计量差异。只核查既有输入，不重跑历史研究。',
 输入='按全部 28153 个差异字段、证券身份、实际引用日期，回到未筛选的公司事实文件。原件和后续披露分别保存。',
 范围='按 CIK、命名空间、币种及期末取原申报所有同起日科目，保留同标签同截止日更长累计期间。另取同标签同起止日其他申报的全部位置，包括早于原件的版本。',
 判断规则='同一来源多次披露只作版本证据。保留其他名称的同值、差额匹配等候选。科目语义、合计结构、身份、供应商抵达及原文须另核，不凭匹配金额推断单位或因果。',
 失败恢复='依据冻结后逐分区原子提交。校验原件和回执摘要，已完成部分重读，不能混用其他规则的定位。',
 输出='差异字段主键、原试算读取链接和完整位置对照。按主键及字段回查，重复引用不合并。')
def save_query(db,sql,path):
    if path.exists():return
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        p=Path(tmp)/'rows.parquet'
        db.execute('copy ('+sql+') to ? (format parquet,compression zstd)',[str(p)]).fetchall()
        os.rename(p,path)
def group(db):
    db.read_parquet(str(INDEX)).create_view('idx')
    sets={i:defaultdict(list) for i in range(16)}
    for c,ns,t,u,b,e,a in db.execute('select distinct cik,ns,tag,currency,begin_day,reportperiod,acc from idx order by all').fetchall():
        sets[int(c)%16][c].append((ns,t,u,b,e,a))
    check(sum(len(v) for v in sets.values())==3289,'CIK数')
    return sets
def runpart(args):
    i,g,h=args;folder=OUT/('%02d'%i)
    guard(folder,6<<30)
    if not folder.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as tmp,zipfile.ZipFile(source) as z:
            csvpath=Path(tmp)/'rows.csv';stage=Path(tmp)/'part';stage.mkdir()
            pack=stage/'金额.parquet';sizes={}
            with csvpath.open('w',encoding='utf8',newline='') as f:
                w=csv.writer(f);w.writerow(COLS)
                for c,keys in g.items():
                    record=json.loads(z.read('CIK'+c+'.json'),parse_float=Decimal)
                    check(int(c)==int(record['cik']),'注册主体')
                    refs={(ns,u,end,a,b) for ns,t,u,b,end,a in keys}
                    compare={(ns,u,end,t,b) for ns,t,u,b,end,a in keys}
                    cum=defaultdict(set)
                    for ns,t,u,b,end,a in keys:cum[ns,u,end,t,a].add(b)
                    n=0
                    for ns in sorted({r[0] for r in keys}):
                        for t,desc in record['facts'][ns].items():
                            for u,vals in desc['units'].items():
                                for pos,v in enumerate(vals):
                                    b=v.get('start')
                                    if not b:continue
                                    end=v['end'];a=v['accn']
                                    if ((ns,u,end,a,b) in refs or (ns,u,end,t,b) in compare or
                                        any(b<d for d in cum.get((ns,u,end,t,a),()))):
                                        w.writerow([c,ns,t,u,pos,b,end,a,v['filed'],v['form'],v['val']]);n+=1
                    sizes[c]=n
            with connect() as db:
                db.execute("copy (select * from read_csv(?,all_varchar=true,header=true)) to ? (format parquet,compression zstd)",
                    [str(csvpath),str(pack)]).fetchall()
                check(db.execute("select count(*) from read_parquet(?)",[str(pack)]).fetchall()[0][0]==sum(sizes.values()),'行数')
            save_new(stage/'回读.json',dict(binding=h,data=sha(pack),sizes=sizes,eligible=False))
            os.rename(stage,folder)
    p=folder/'回读.json';rec=read(p)
    check(sha(folder/'金额.parquet')==rec['data'] and rec['binding']==h and g.keys()==rec['sizes'].keys(),'分区')
    return str(p),sha(p),sum(rec['sizes'].values())
def run():
    guard(OUT,7<<30)
    check(sha(BOUND)=='823f204724353ae2541874b5531a854202b8bbaabf90ae119df4b8c66b3f1f97' and sha(UP)==read(BOUND)['program']
      and sha(source)=='5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e','依据')
    OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db:
        prepare(db)
        save_query(db,"select * from gaps order by ticker,dimension,date,reportperiod,item",INDEX)
        check(db.execute("""select count(*) from ((select * from gaps except all select * from read_parquet(?))
         union all (select * from read_parquet(?) except all select * from gaps))""",[str(INDEX)]*2).fetchall()[0][0]==0,'覆盖')
        save_query(db,"""select g.ticker,g.dimension,g.date,g.reportperiod,g.item,g.security_id,g.cik,g.acc,g.ar,
            u.ordinal,u.observation_date,u.dependency,u.branch_key,u.security_id prior_id,u.cik prior_cik,u.acc prior_acc,
            case when g.item='gp' then u.gp when g.item='cor' then u.cor else u.revenue end::bigint prior_value
            from gaps g join (select *,case when reads_gp then 'GP' else 'REVENUE_COR' end branch_key from u) u
            on g.ticker=u.code and g.dimension=u.dimension and g.date=u.date and g.reportperiod=u.reportperiod
            and (g.item='gp' and u.reads_gp or g.item<>'gp' and u.reads_revenue_cor)
            order by g.ticker,g.dimension,g.date,g.reportperiod,g.item,u.observation_date""",USES)
        stats=db.execute("""select count(*),count(distinct(ticker,dimension,date,reportperiod,item)),
             count(distinct(security_id,observation_date)),countif(security_id is distinct from prior_id or cik is distinct from prior_cik
             or ar is distinct from prior_value),countif(prior_acc is distinct from acc)
             from read_parquet(?)""",[str(USES)]).fetchall()[0]
        check(stats[:4]==(30200,5792,15377,0),'历史核对')
        gs=group(db)
    cfg=dict(program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),policy=POLICY,source=sha(BOUND),archive=sha(source),
      index=sha(INDEX),uses=sha(USES),stats=list(stats),groups={str(i):sorted(g) for i,g in gs.items()},columns=COLS,eligible=False)
    h=save_new(SCOPE,cfg);parts={};total=0
    with ProcessPoolExecutor(max_workers=3) as pool:
        for p,d,n in pool.map(runpart,[(i,g,h) for i,g in gs.items()]):
            parts[p]=d;total+=n
            if len(parts)%4==0:print(len(parts),total,flush=True)
    check(len(parts)==16 and total>=28152,'分区数')
    result=dict(binding=h,parts=parts,total=total,eligible=False)
    print(save_new(REPORT,result),stats,total)
    check(read(REPORT)==result,'复读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
