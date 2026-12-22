from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from research_unknown_windows import REPORT as WIN,UN,NOTE,ROLE,QUEUE,CAL,SRC,sources,csv,gzip
from bisect import bisect_left,bisect_right
from collections import defaultdict
DEST=OUT/'资格疑点影响复核'
REPORT=DEST/'价格与历史主体独立重验.json'
POLICY=dict(BASE,目标='独立检查未知状态对旧研究引用的影响，按已有数值和股类冲突分级，避免把潜在窗口全部当作错误。',
 范围='旧价格三用途2015至2025全部批次、原未知记录、前序主体资料及复验并集。',
 输入='原试算逐行引用，交易日历、历史登记日期、原始主体辅助信息，旧复查队列。',
 判断规则='按日历索引重建报价位置，递推用二分法找闭区间并计数；按同主体分段用严格前序取申报。按唯一键对照。',
 容差='日期、键、源行号与原试算引用数值零差异。仅原价与组合单位相同且普通股不同并有普通股报送才进入股类优先核对。',
 业务边界='仅复核既有产物引用，未重算指标。未得数窗口保留为依赖，不认定错误。不默认历史证券应入池，不以本复核签发资格。',
 输出='按用途及有值与否拆分的复查表，股类优先线索和既有队列交集。',
 独立验收='二分法与日期连接结果逐键相等；窗口日期、实际源行、值、上次复验及同日边界逐项比较，资格与应用均为零。')
def init(db):
    pins={}
    sources(db,pins,[(WIN,'a777699527390bcd6e244a7f4d8289f525fd5329f9a7bad257a385d42a5d50f6',
       [('价格引用','pt'),('递推范围','rr'),('实际影响','affected'),('复验并集','merged')]),
      (UN,'8a293358f59358b17c96c456cd9922ae8ab9872c4b4e9ac95d4c4e12a2f02550',[('未知状态','u'),('原缺口','g')]),
      (NOTE,'298d1ba2f09adff7a8528fb6f75eb43014a7de49b5cab9649f8fed5ba81c41cc',[('缺口交叉','notes')]),
      (ROLE,'a18eb81a67d8a0bec809e55b1392079a7f9a21c7cb4d9928f2164ea4603367b2',
       [('原未知逐键','diag'),('申报信息','ev'),('申报日主体','issuerdays'),('原主体核查','cg')]),
      (QUEUE,'100b40d5fef2a384d4cd14fb86ab41c3fd0c997dbad2572956a532ccc89ab4b9',[('复验并集','lastq')])])
    ref=read(WIN)['source']
    def pin(p):
        pins[str(p)]=sha(p);check(pins[str(p)]==ref[str(p)],p.name);return p
    pin(CAL)
    records=read(pin(SRC/'范围.json'))['files'].values()
    for name in ('price188','price77','month56'):
        paths=[str(pin(Path(x['output']['path']))) for x in records if x['lane']==name]
        db.read_parquet(paths,hive_partitioning=False).create_view(name)
    return pins
def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    def batches(s):
        result=q(s)
        while rows0:=result.fetchmany(20000):yield from rows0
    def same(left,right):
        check(not q(f'(({left}) except all ({right})) union all (({right}) except all ({left})) limit 1').fetchall(),'双向差集')
    same('select id,sym,lo,d,monthly,asof_day,why from u','select id,sym,lo,d,monthly,asof_day,why from diag')
    same('select id,d,monthly,asof_day,why from notes','select id,d,monthly,asof_day,why from g')
    same('select id,d,asof_day,purpose from merged','select id,d,asof_day,purpose from lastq union select id,d,asof_day,purpose from affected')
    dates=defaultdict(list);clocks=[]
    for name,col in [('ev','filed'),('issuerdays','when0')]:
        history=defaultdict(list)
        for i,s,l,t in q(f'select distinct id,sym,lo,{col} from {name} order by 4').fetchall():
            history[i,s,l].append(t)
        clocks.append(history)
    n=0
    for i,s,l,t,r,a in batches('select id,sym,lo,asof_day,filed,when0 from diag order by asof_day'):
        n+=1
        for h,x in zip(clocks,(r,a)):
            v=h.get((i,s,l),());k=bisect_left(v,t)
            check((v[k-1] if k else None)==x,'严格前序')
        if not dates[i] or dates[i][-1]!=t:dates[i].append(t)
    check(n==1208922 and len(dates)==1823,'原未知')
    with gzip.open(CAL,'rt') as f:days=sorted(set(row['session_date'] for row in csv.DictReader(f)))
    last=[d for d,e in zip(days,days[1:]) if d[:7]!=e[:7]]+[days[-1]]
    di={d:k for k,d in enumerate(days)};mi={d:k for k,d in enumerate(last)}
    expected={(i,d,p,t):(e,v,pos,val) for i,d,p,t,e,v,pos,val in q('select id,d,purpose,dt,asof_day,valued,pos,val0 from pt').fetchall()}
    actual={(i,d):(e,v,f,l,z) for i,d,e,v,f,l,z in q('select id,d,asof_day,valued,first_hit,last_hit,n from rr').fetchall()}
    check(len(expected)==22533 and len(actual)==464437,'原窗口')
    totals={}
    for lane,cols in [('price188','lag_day,lag_source_row_id,current_source_row_id,lag_close,current_close,modeled_roc_pct'),
                      ('month56','source_row_ids,closeadj,modeled_return'),('price77','seed_date,modeled_natr_pct')]:
        total=q('select count(*) from '+lane).fetchall()[0][0]
        check(total==(346942 if lane=='month56' else 7265747),'全批')
        kept=0
        for sid,d,*row in batches(f"select security_id,observation_date,{cols} from {lane} where security_id in (select 'SHARADAR:'||id from diag)"):
            i=int(sid.split(':')[1]);ts=dates[i];k=di[d];v=row[-1] is not None
            if lane=='price77':
                check(row[0] is not None and row[0]<=d,'起始日')
                a=bisect_left(ts,row[0]);b=bisect_right(ts,d)
                if b>a:
                    check(actual.pop((i,d))==(days[k+1],v,ts[a],ts[b-1],b-a),'递推日期')
                    kept+=1
                continue
            if lane=='month56':
                p='MOM12_1';e=d;j=mi[d];points=last[j-12:j];pos,values=row[:2]
            else:
                p='ROC10';e=days[k+1];points=[days[k-10],d];pos=row[1:3];values=row[3:5]
                check(row[0]==points[0],'跨期')
            check(len(points)==len(pos)==len(values),'位置')
            for t,r,x in zip(points,pos,values):
                a=bisect_left(ts,t)
                if a<len(ts) and ts[a]==t:
                    check(expected.pop((i,d,p,t))==(e,v,r,x),'逐点')
                    kept+=1
        totals[lane]=[total,kept]
    check(not actual and not expected,'未覆盖')
    q("""create temp table alert as select distinct id,asof_day dt,share0,rawclose,kb_close,unit_close
         from notes where has_share and rawclose=unit_close and rawclose<>kb_close""")
    q("""create temp table leads as select p.id,p.d,p.asof_day,p.purpose,p.dt,p.valued,p.pos,p.val0,
        a.share0,a.rawclose,a.kb_close,a.unit_close,p.known0,false eligible from alert a join pt p using(id,dt)""")
    same("select id,d,purpose,dt from leads","select id,d,purpose,dt from pt where price_hint='UNIT_CLOSE_ONLY'")
    q("""create temp table ranking as select a.*,case when not a.valued then 'NO_VALUE'
       when l.id is not null then 'CLASS_PRICE'
       when a.purpose='NATR14' then 'SEED_OVERLAP' else 'CHECK_INPUT' end tier
       from affected a left join (select distinct id,d,purpose from leads) l using(id,d,purpose)""")
    check(facts('select count(*),countif(eligible),countif(not known0) from ranking')==[[480142,0,472407]],'并集分母')
    return dict(strict_prior=n,totals=totals,leads=facts('select share0,dt,purpose,count(*),countif(valued),countif(known0) from leads group by all order by 1,2,3'),
      triage=facts('select tier,purpose,count(*),countif(not known0) from ranking group by all order by 1,2'),
      cg=facts('select count(*),countif(monthly),countif(original_cik=second_cik) from cg'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('交集分层','ranking','id,d,purpose'),('股类核查','leads','id,d,purpose,dt')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
