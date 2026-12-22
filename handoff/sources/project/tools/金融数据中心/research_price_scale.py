"""Check the existence of one common scale for the prices inside each flagged input window. Never calculate signals."""
from decimal import Decimal,localcontext
from tempfile import TemporaryDirectory
from research_split_events import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,RULE,PLAN,connect,
    save_new,K,MASTER,VERSION,YEARS,QUOTES,persist,inputs,REPORT as EVENTS,DEST as E,POLICY as BASE)
from research_split_validation import REPORT as REPLAY,DEST as TEST
from research_quote_windows import REPORT as WIN,OUT as W
from research_quote_windows_check import REPORT as AUDIT
from research_price_reference import original
from research_span import config
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'倍率与窗口'
REPORT=DEST/'窗口可比性.json'
POLICY=dict(BASE,目标='识别完整窗口中相同的单一正倍数能否解释价格差异，区分稳定比例、跨期跳变和参照缺失。',
 范围='仅原行情具备输入、参照完整且至少一个所需值差异超过1%的三个指标窗口。全量原观察和原因仍在前序索引。年度、预热历史、零量和换码限制均不删。',
 判断规则='同一窗口的所有S/K比值相等为精确同倍。否则当最大比值乘99不超过最小比值乘101，存在一个正倍数使每项差异都不超过1%。仅后验诊断；不以拟合所得比例改价。另记大差异位置能否由拆股链解释。',
 核验依据='旧窗口实际依赖、原分区、十进制Kibot原件、逐日差异与事件重放。NATR两段种子独立，首日只引用收盘。',
 输出='按证券、观察日、用途记录覆盖完整的大差异窗口、端点极值行与明确的证据限制。只记录诊断，不写实际价格或收益。',
 业务边界='允许误差的倍数假设不证明数值无影响。只允许精确同倍用于说明比例关系。实际历史时点、复权、零量及主体限制仍在。不能作为训练特征。',
 独立验收='以精确整数交叉乘积复验，另用数值近似及不确定边界反例对照，所有窗口数与上次全量核验分母逐项一致。',
 完成条件='全部触发位置可回查、停牌和身份限制保留、无回填、无正式用途。')
def init(db):
    refs,source=inputs()
    for p,h in [(EVENTS,'4bfbdb0ead6cad07248a9e6e0ee12033c6389d96cf1d6caecc82bad03b9217bc'),
        (REPLAY,'da4c224a57b95d4a46e00f90c2da7d5718d60897c26c1e52d9381e245991e5cc'),
        (WIN,'dc6800f2d1e24bbbee61c48ccc048fe2d78ab1fc9a4817a52ab06509fdf3322f'),
        (AUDIT,'3a5c6bbdda6b184bddca8138c967fdd35affa8d5b6e1c205b834967311d7170f')]:refs[str(p)]=h
    for p,tag,folder in [(EVENTS,'日线诊断',E),(EVENTS,'事件序列',E),(REPLAY,'事件敏感性',TEST)]:
        refs[str(folder/(tag+'.parquet'))]=read(p)['files'][tag+'.parquet']
    obs=[]
    for y,h in read(WIN)['parts'].items():
        p=W/y/'核对.json';obs.append(str(p.parent/'观察风险.parquet'))
        refs[str(p)]=h;refs[obs[-1]]=read(p)['files']['观察风险.parquet']
    check(all(sha(Path(k))==v for k,v in refs.items()),'依据')
    for name,path in [('obs',obs),('p',[source[y][0] for y in YEARS]),('m',str(MASTER)),('kb_full',str(K/'full.parquet')),
         ('diag',str(E/'日线诊断.parquet')),('steps',str(E/'事件序列.parquet')),('six',str(TEST/'事件敏感性.parquet'))]:
        db.read_parquet(path,hive_partitioning=False).create_view(name)
    q=db.execute
    q("""create temp table targets as select id,d,if(monthly,3,1) lane,a_risk risk,a_change changed,issue
       from obs where a_state='PRESENT' and a_risk&7=0 and a_risk&16>0
       union all select id,d,2,b_risk,b_change,issue from obs
        where not monthly and b_state='PRESENT' and b_risk&7=0 and b_risk&16>0""")
    check(q("select lane,count(*),count(distinct (id,d)) from targets group by 1 order by 1").fetchall()==
        [(1,741672,741672),(2,1951303,1951303),(3,67592,67592)],'旧键')
    q("""create temp table event_days as with tracks as (
          select s.ticker,s.event_day,s.step,s.different,s.late,s.unresolved,
          countif(six_days=s.step) over(partition by s.ticker order by s.event_day desc) supported,
          count(*) over(partition by s.ticker order by s.event_day desc) n
          from steps s join six using(ticker,event_day))
       select d.id,d.d,d.large_bits,d.residual,
          case when d.residual is null then 0 when t.n=t.supported then 2 else 1 end corroborated
          from diag d left join tracks t on d.ticker=t.ticker and d.next_event=t.event_day""")
    return refs
def unit(x):
    v=Decimal(x)*10**12
    check(v>0 and v==int(v),'价格表示精度')
    return int(v)
def lower(a,b):
    return a[0]*b[1]<b[0]*a[1]
def classify(lo,hi):
    left=hi[0]*lo[1];right=lo[0]*hi[1]
    check(left>=right>0,'区间')
    if left==right:return 1
    return 2 if left*99<=right*101 else 3
def probe():
    for p,q,c in [(1,1,1),(2,2,1),(99,101,2),(99000000,101000001,3),(100,101,2),(1,4,3)]:
        check(classify((p*7,7),(q*3,3))==c,'区间边界')
def code(n,d,bit,flag,res,proof,pos):
    u,v=unit(n),unit(d)
    large=100*abs(u-v)>v
    if bit:check(large==bool(flag&bit),'单项差异回放')
    category=0 if not large else 3 if res is None or res&bit else 1 if proof==2 else 2
    return (u,v,pos,category)
def ranges(series):
    low=high=None;worst=0
    for val in series:
        if low is None or lower(val,low):low=val
        if high is None or lower(high,val):high=val
        worst=max(worst,val[3])
        yield low,high,worst
def emit(out,i,d,lane,pair):
    lo,hi,worst=pair
    check(worst and lo and hi,'无触发')
    out.write(f'{i},{d},{lane},{classify(lo,hi)},{lo[2]},{hi[2]},{0 if lane==3 else worst}\n')
def compute(db,path):
    _,days=config()
    ends=list({d[:7]:j for j,d in enumerate(days)}.values());months={v:ends[t-12:t] for t,v in enumerate(ends) if t>=12}
    order={v:k for k,v in enumerate(days)}
    q=db.execute
    q("create temp table dates as select unnest(?) d,unnest(?) seq",[days,list(range(len(days)))])
    q("""create temp table active as select id,min(d) filter(lane=2) first_n,max(d) filter(lane=2) last_n,
           countif(lane=1)>0 roc,countif(lane=3)>0 mom from targets group by id""")
    q("""create temp table indicators as select id,d,bit_or(1<<(lane-1)) flag from targets group by id,d""")
    original(db)
    rec=q("""select x.id,t.seq,p.close,p.high,p.low,p.closeadj,k.cl,k.hi,k.lo,k.flags,
       f.ref_close,f.flags,x.roc,x.mom,x.first_n,x.last_n,coalesce(a.flag,0),coalesce(z.large_bits,0),z.residual,z.corroborated
       from p join m on p.ticker=m.ticker and m.price_role='stocks' join active x on m.permaticker::int=x.id
       join dates t on p.date=t.d left join ref k on k.ticker=p.ticker and k.date=p.date
       left join kb_full f on f.ticker=p.ticker and f.date=p.date
       left join indicators a on a.id=x.id and a.d=t.d left join event_days z on z.id=x.id and z.d=t.d
       order by x.id,t.seq""")
    prior=None;seed=order['2018-01-02'];mset=set(ends)
    with path.open('x',buffering=2**20) as out:
        while batch:=rec.fetchmany(40000):
            for i,j,c,h,l,adj,r,hr,lr,flags,full,ff,roc,mom,start,end,fired,large,res,proof in batch:
                if i!=prior:
                    prior=i;closes={};mon={};low=high=None;worst=0;previous=-1
                check(j>previous,'日历顺序')
                if j==seed:low=high=None;worst=0
                previous=j;d=days[j]
                if mom and j in mset and full is not None and not ff&15:
                    mon[j]=code(adj,full,0,0,None,0,j*4+3)
                if r is not None and not flags&15:
                    close=code(c,r,8,large,res,proof,4*j)
                    closes[j]=close
                    if end is not None and d<=end:
                        legs=[close]
                        if j not in (0,seed):
                            legs.extend([code(h,hr,2,large,res,proof,4*j+1),code(l,lr,4,large,res,proof,4*j+2)])
                        for x in legs:
                            if low is None or lower(x,low):low=x
                            if high is None or lower(high,x):high=x
                            worst=max(worst,x[3])
                if fired&1:emit(out,i,d,1,list(ranges((closes[j-10],closes[j])))[-1])
                if fired&2:emit(out,i,d,2,(low,high,worst))
                if fired&4:emit(out,i,d,3,list(ranges(mon[k] for k in months[j]))[-1])
            guard(path,4<<30)
def run():
    guard(OUT,9<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp,localcontext() as ctx:
        ctx.prec=90
        refs=init(db);probe()
        target=Path(tmp)/'review.csv';compute(db,target)
        db.execute("""create temp table results as select t.*,v.category,v.small_pos,v.big_pos,v.event_support,false eligible
           from read_csv(?,header=false,columns={'id':'int','d':'varchar','lane':'int','category':'utinyint',
            'small_pos':'int','big_pos':'int','event_support':'utinyint'}) v join targets t using(id,d,lane)""",[str(target)])
        target.unlink()
        check(db.execute("""select count(*),count(distinct (id,d,lane)),countif(eligible),countif(lane!=3 and event_support=0)
           from results""").fetchall()==[(2760567,2760567,0,0)],'范围')
        stats=[list(r) for r in db.execute("""select lane,category,count(*),count(distinct id),countif(event_support=1),
            countif(event_support=2),countif(risk&128>0),countif(risk&32>0),countif(changed>0)
            from results group by 1,2 order by 1,2""").fetchall()]
        files=persist(db,Path(tmp),[('范围诊断','results','lane,id,d')])
        doc=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,source=refs,policy=POLICY,files=files,
            lanes=['ROC10','NATR14','MOM12_1'],categories=['EXACT_SCALE','WITHIN_BAND','NOT_UNIFORM'],
            columns=['lane','category','n','ids','all_large_days_six_supported','all_large_days_event_only','history','zero','changed'],
            stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'读回')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批倍率核对.lock'):run()
