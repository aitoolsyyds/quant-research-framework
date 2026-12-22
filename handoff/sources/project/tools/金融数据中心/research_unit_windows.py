"""Intersect class evidence with each dated dependency; never calculate factor values or infer a missing security."""
import gzip,csv
from research_unit_chain import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,inputs,REPORT as PRIOR,PRIOR as MARKET,POLICY as BASE)
from research_quote_windows import REPORT as WINDOWS,METHODS
from research_panel import SRC
from research_span import CAL
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'股类与窗口'
REPORT=DEST/'历史试算股类依赖.json'
POLICY=dict(BASE,目标='识别资格日已跨产品但回看行情仍有单位证券线索的旧观察。核对已产生数值和原本缺值两类。只输出审核标记。',
 范围='2015至2025全528份旧试算，覆盖2014预热，资格日延伸至2026年1月2日。按历史股类证据区间定位。无身份键和仅后缀提示仍保留原队列。',
 输入='全部证券分离原件、同码交接、交易所产品区间、历史时钟与旧试算状态及方法版本。按期末提示反查区间，禁止用于时点特征。',
 判断规则='ROC用两端，NATR用两套实际种子至观察日，动量查全部12个月末，毛利资产仅查历史资格。区间内与跨界分别保留，时钟和状态与原观察核对。',
 输出='股类区间、逐观察与区间关联和去重的用途键。原始值及榜单不读不改。仅作审核候选，未成立正式资格。',
 业务边界='区间证据并非每日实证。未来得知的身份不回填到过去，旧试算有值不证明可用，旧缺值也不跳过。此处不推定交易日成交或财报延续。',
 核验依据='原方法绑定的交易日、截止时间、NATR种子、ROC滞后端、交易所和季度核对位置。',
 独立验收='按全交易日逐位置重放输入掩码，对照原始状态与日期，查同日、跨月、月末回看、重置和区间首尾。',
 完成条件='分用途核对全部冻结键，标明受影响部分原状态并保留无命中分母，独立核对后仍按真实授权另行验收。')
LANES={'price188':'ROC10','price77':'NATR14','month56':'MOM12_1','fiscal':'GP_AT'}
def bind(db):
    pins=inputs(db)
    def add(p,h):
        check(sha(p)==h,'版本变化 '+p.name);pins[str(p)]=h
    add(PRIOR,'50a5686a43384e22231ae065a7a318b31027d31277bbf90256bf1db86a5edc75')
    add(MARKET,read(PRIOR)['source'][str(MARKET)])
    add(WINDOWS,'dc6800f2d1e24bbbee61c48ccc048fe2d78ab1fc9a4817a52ab06509fdf3322f')
    add(SRC/'范围.json','23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e')
    for k,h in METHODS.items():add(SCRIPT.parents[1]/'历史因子批次'/(k+'.py'),h)
    for t,ref,k in [('events0',PRIOR,'两侧代码区间'),('market0',MARKET,'产品来源')]:
        p=ref.parent/(k+'.parquet');add(p,read(ref)['files'][p.name]);db.read_parquet(str(p)).create_view(t)
    cfg=read(SRC/'范围.json')['files']
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f) if '2014'<=r['session_date'][:4]<='2025']
    check(len(days)==3018 and days[0]=='2014-01-02' and days[1007]=='2018-01-02','种子')
    q=db.execute
    q('create temp table cal as select unnest(?) d,unnest(?) i',[days,list(range(len(days)))])
    q("""create temp table ends0 as select max(d) d,row_number() over(order by max(d)) n from cal group by left(d,7)""")
    counts={}
    for lane,purpose in LANES.items():
        paths=[]
        for r in cfg.values():
            if r['lane']!=lane:continue
            path=r['output']['path'];add(Path(path),r['output']['sha256']);paths.append(path)
        check(len(paths)==132 and len(set(paths))==132,'月份')
        db.read_parquet(paths,hive_partitioning=False).create_view('original',replace=True)
        month=lane in ('fiscal','month56')
        extra={'price188':',lag_day','price77':',seed_date,prefix_sessions','month56':'','fiscal':''}[lane]
        col='numerical_state' if lane=='fiscal' else 'numerical_status'
        q(f"""create temp table {lane} as select split_part(security_id,':',2)::int id,observation_date d,cutoff_utc,
         {col} old_state{extra} from original""")
        n=346942 if month else 7265747
        check(q(f"""select count(*),countif(o.id is null or p.id is null or o.old_state is null)
            from {lane} o full join (select id,d,cutoff_utc from panel where monthly=?) p
            using(id,d,cutoff_utc)""",[month]).fetchall()==[(n,0)],'模型键 '+purpose)
        counts[purpose]=n
    check(not q("""select 1 from price77 a join cal using(d) where seed_date is distinct from
       if(i>=1007,'2018-01-02','2014-01-02') or prefix_sessions is distinct from i+1-if(i>=1007,1007,0) limit 1""").fetchall(),'递推')
    check(not q("""select 1 from price188 a join cal c using(d) left join cal z on z.i=c.i-10
        where z.d is null or a.lag_day is distinct from z.d limit 1""").fetchall(),'滞后')
    return pins,counts
def windows(db):
    q=db.execute
    q("""create temp table segments as with r as (
       select distinct id,sym,lo,hi,product_hint from market0)
       select coalesce(s.owner_id,r.id) id,coalesce(s.sym,r.sym) sym,coalesce(s.lo,r.lo) lo,coalesce(s.hi,r.hi) hi,
         s.id event_id,s.boundary,s.side0,s.status,r.product_hint,s.unit_quarters,s.possible_quarters,s.different_quarters,
         coalesce(s.filing_example,false) filing_example,false eligible
       from events0 s full join r on s.owner_id=r.id and s.lo=r.lo and s.hi=r.hi and s.sym=r.sym""")
    check(not q("""select 1 from segments s left join intervals i using(id,sym,lo,hi)
        where i.id is null or s.lo>=s.hi union all select 1 from segments group by id,lo having count(*)>1 limit 1""").fetchall(),'区间')
    q("""create temp table daily as select p.id,p.d,p.asof_day,p.cutoff_utc,p.a_state,p.b_state,
       a.old_state old_a,b.old_state old_b,a.lag_day,b.seed_date from panel p
       join price188 a using(id,d) join price77 b using(id,d) where not monthly and p.id in (select id from segments)""")
    q("""create temp table endpoints as select t.d,z.d endpoint,t.n-z.n offset_m from ends0 t
        join ends0 z on z.n between t.n-12 and t.n-1 where t.d>='2015-01-01'""")
    q("""create temp table monthly as select p.id,p.d,p.asof_day,p.cutoff_utc,p.a_state,p.b_state,
       a.old_state old_a,b.old_state old_b from panel p join month56 a using(id,d) join fiscal b using(id,d)
       where p.monthly and p.id in (select id from segments)""")
    q("""create temp table intersections as with daily_impact as (
       select d.id,d.d,false monthly,d.asof_day,d.cutoff_utc,d.old_a,d.old_b,d.a_state,d.b_state,s.lo,s.hi,
       (s.lo<=d.asof_day and d.asof_day<s.hi) at_decision,
       ((s.lo<=lag_day and lag_day<s.hi)::int+2*(s.lo<=d.d and d.d<s.hi)::int) mask,
       if(r.start_i is null,0,greatest(0,least(c.i+1,r.end_i)-greatest(r.start_i,if(d.d>='2018-01-02',1007,0)))) prefix_count
       from daily d join segments s using(id) join cal c using(d)
       left join (select id,lo,min(i) start_i,max(i)+1 end_i from segments join cal on d>=lo and d<hi group by 1,2) r using(id,lo)
       where s.lo<=d.asof_day and (d.seed_date<s.hi or d.lag_day<s.hi or d.asof_day<s.hi)),
       monthly_impact as (
       select p.id,p.d,true monthly,p.asof_day,p.cutoff_utc,p.old_a,p.old_b,p.a_state,p.b_state,s.lo,s.hi,
       (s.lo<=p.asof_day and p.asof_day<s.hi) at_decision,
       bit_or(if(s.lo<=x.endpoint and x.endpoint<s.hi,1<<(x.offset_m-1)::int,0)) mask,0 prefix_count
       from monthly p join segments s using(id) join endpoints x on x.d=p.d group by all)
       select * from (from daily_impact union all from monthly_impact)
       where at_decision or mask>0 or prefix_count>0""")
    q("""create temp table impact as with folded as (
         select id,d,monthly,asof_day,cutoff_utc,old_a,old_b,a_state,b_state,bool_or(at_decision) admission,
             bit_or(mask) bits,sum(prefix_count)::int prefix_n,count(*) segments
         from intersections group by all)
       select id,d,monthly,asof_day,cutoff_utc,admission,segments,
           if(monthly,'MOM12_1','ROC10') purpose,old_a old_state,a_state input_state,bits price_mask,
           bit_count(bits)::int used_days,false eligible from folded where admission or bits>0
       union all
       select id,d,monthly,asof_day,cutoff_utc,admission,segments,if(monthly,'GP_AT','NATR14'),
           old_b,b_state,null,prefix_n,false from folded where admission or prefix_n>0""")
    check(not q("""select 1 from impact group by id,d,purpose having count(*)<>1
      union all select 1 from impact where eligible or used_days<0 or (not admission and used_days=0) limit 1""").fetchall(),'用途键')
    return [list(r) for r in q("""select purpose,admission,used_days>0 price_hit,count(*),count(distinct id),
      countif(old_state in ('VALID','FINITE')),countif(input_state in ('PRESENT','FINITE'))
      from impact group by 1,2,3 order by 1,2,3""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,counts=bind(db);stats=windows(db)
        files=persist(db,Path(tmp),[('证据区间','segments','id,lo'),('窗口反查','intersections','id,d,monthly,lo'),
           ('用途影响','impact','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['purpose','admission','price_hit','n','ids','old_numeric','present'],
           counts=counts,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
