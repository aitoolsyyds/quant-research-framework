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
from research_unit_reports import REPORT as RR,inputs,sources
from research_class_roc_check import REPORT as LAST,PAIR
from research_unknown_check import REPORT as CHECK,UN,WIN,ROLE
from research_same_day import SNAP
from research_month_notices import ROOT,lookup,CAL,csv,gzip
from io import TextIOWrapper
DEST=OUT/'拆分事件及研究价格对应'
REPORT=DEST/'全期拆分事件映射.json'
POLICY=dict(BASE,目标='按全部拆分事件核对历史股类，避免只认同名去尾U和跨交易所漏接。',
 范围='D007所有spacunitseparation，原850组后缀对照，全部组合单位未知记录，实际ROC、月度和递推历史交集。',
 输入='公司行动原始ZIP、证券主档和有效区间、原调查与旧试算引用、交易所变化。',
 判断规则='同一永久编号、拆分日、单位、转入转出代码逐项对齐。后缀只做对照。保留不同市场历史分段，不把交易所转板日当作分拆。区分交易日和记载日。',
 核验依据='原始D007重新逐行提取，连接标准化事件和历史区间，保留无法反向连接的事件或缺前段。',
 业务边界='本表只定位输入及供应商区间。不得将供应商日期当作独立证券的首日交易或跨类拼接凭证。主档代码不覆盖历史代码。',
 容差='代码、日期及永久编号精确。旧键两向一致，保留未知、冲突、无值与其依赖。',
 输出='全事件、原对照差集、单位决策时点、实际价格位置及递推依赖。按用途和版本回查。',
 独立验收='原ZIP逐行与标准化视图双向比。按原始时钟与公开文件复核单独交易边界，压缩到区间后按时点反解。')
def init(db):
    pins=inputs(db);q=db.execute
    sources(db,pins,[(RR,'7c81623a7234d12c1c812ab12d43a3d8913a0a9ef1ccb23a723452710d5b1d43',[('全部边界','b')]),
        (UN,'8a293358f59358b17c96c456cd9922ae8ab9872c4b4e9ac95d4c4e12a2f02550',[('未知状态','u')]),
        (WIN,'a777699527390bcd6e244a7f4d8289f525fd5329f9a7bad257a385d42a5d50f6',[('价格引用','pt'),('递推范围','rec0'),('实际影响','impact')]),
        (PAIR,'4dd7cfc3ca992d6d95de73e25c3648743345184b729d10d924a590dd3da185b9',[('分组','pairs0')]),
        (LAST,'37a2ce2a3fdbcd6415c14de60df1174823a6658ec3a7a6878e0f9b1ca6f6b153',[('独立分类','verified')])])
    p=Path(read(SNAP)['actions']['path'])
    check(pins[str(p)]==sha(p)=='a8f0059843158ede88bacc38823d02f304ebfbc9a378c1be6ef41bb58b1f1a5a','原件')
    with ZipFile(p) as z,TextIOWrapper(z.open('actions.csv'),encoding='utf8',newline='') as f:
        rd=csv.DictReader(f)
        data=[(n,r['date'],r['action'],r['ticker'],r['contraticker'],r['contraname']) for n,r in enumerate(rd,2)
           if r['action'] in ('spacunitseparation','tickerchangefrom','tickerchangeto','exchangefrom','exchangeto')]
    q("""create temp table orig as select unnest(?) ordinal0,unnest(?) dt,unnest(?) k,unnest(?) ticker,
        unnest(?) sym,unnest(?) other0""",[list(x) for x in zip(*data)])
    return pins
def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table norm as select date::varchar dt,action k,ticker,contraticker sym,contraname other0 from acts
       where action in ('spacunitseparation','tickerchangefrom','tickerchangeto','exchangefrom','exchangeto')""")
    check(not q("""(select * exclude(ordinal0) from orig except all from norm)
        union all (from norm except all select * exclude(ordinal0) from orig) limit 1""").fetchall(),'原件对应')
    q("""create temp table transfers as select a.ordinal0 event_line,a.dt start0,a.ticker,a.sym unit0,m.permaticker id,m.cik,m.venue,
      i.lo,j.sym share0,j.hi,f.ordinal0 from_line,t.ordinal0 to_line,j.sym||'U'=a.sym suffix0,
      (select count(distinct x.ticker) from norm x where x.k='spacunitseparation' and x.sym=a.sym) names0,
      exists(select 1 from norm e where e.ticker=a.ticker and e.dt<m.lo::varchar and e.k in ('tickerchangeto','tickerchangefrom')) early_change,
      false eligible from orig a left join master m on m.ticker=a.ticker
      left join intervals i on i.id=m.permaticker and i.sym=a.sym and i.hi=a.dt
      left join intervals j on j.id=m.permaticker and j.lo=a.dt
      left join orig f on f.dt=a.dt and f.ticker=a.ticker and f.k='tickerchangefrom' and f.sym=a.sym
      left join orig t on t.dt=a.dt and t.ticker=a.ticker and t.k='tickerchangeto' and t.sym=j.sym
      where a.k='spacunitseparation'""")
    check(facts('select count(*),count(distinct event_line),count(to_line),count(id) from transfers')==[[1422]*4],'D007')
    q("""create temp table baseline as select b.id,b.share0,b.unit0,b.start0,b.lo,b.hi,t.event_line,
        t.from_line,t.to_line,false eligible from b left join transfers t using(id,share0,unit0,start0) where b.control0""")
    q("""create temp table segments as select event_line,id,unit0,lo,lo base_lo,start0,'DIRECT' mapping,
       null::varchar venue_from,null::varchar venue_to from transfers where lo is not null
       union all select t.event_line,t.id,t.unit0,a.lo,t.lo,t.start0,'EXCHANGE',x.other0,y.other0
       from transfers t join intervals a on t.id=a.id and a.sym=t.unit0 and a.hi=t.lo
       join orig x on x.ticker=t.ticker and x.dt=t.lo and x.k='exchangefrom'
       join orig y on y.ticker=t.ticker and y.dt=t.lo and y.k='exchangeto' and x.other0<>y.other0""")
    q("""create temp table axis as select u.id,u.d,u.monthly,u.asof_day,u.sym,u.lo,u.hi,s.event_line,s.start0,s.mapping,
        s.venue_from,s.venue_to,false eligible from u left join segments s on u.id=s.id and u.lo=s.lo and u.sym=s.unit0
        and u.asof_day>=s.lo and u.asof_day<if(s.mapping='EXCHANGE',s.base_lo,s.start0)
        where u.why='UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION'""")
    check(facts('select count(*),count(distinct(id,d,monthly)),count(event_line) from axis')==[[30605]*3],'分母')
    q("""create temp table direct0 as select p.id,p.purpose,p.d,p.asof_day,p.dt,p.valued,p.pos,p.known0,t.event_line,
       t.unit0,t.share0,t.lo,t.start0,t.hi,t.early_change,t.names0,t.suffix0,p.ticker old_name,t.ticker active_name,
       p.ticker<>t.ticker master_change,v.kind,v.both0,false eligible
       from pt p left join transfers t on t.id=p.id and t.lo<=p.dt and p.dt<t.start0 and t.unit0=p.sym
       left join verified v on p.purpose='ROC10' and p.id=v.id and p.d=v.d""")
    q("""create temp table rolling as select r.*,t.event_line,t.unit0,t.share0,t.start0,t.hi,t.suffix0,t.early_change
       from rec0 r left join transfers t on t.id=r.id and r.first_hit>=t.lo and r.last_hit<t.start0""")
    check(facts('select count(*),count(distinct(id,d,purpose,dt)),count(event_line) from direct0')==[[22533]*3] and
      facts('select count(*),count(distinct(id,d)),count(event_line) from rolling')==[[464437]*3],'窗口')
    q("""create temp table mapped as select distinct id,d,purpose,event_line,valued,known0,false eligible from direct0
       union all select id,d,'NATR14',event_line,valued,known0,false from rolling""")
    check(not q("""(select id,d,purpose,valued,known0 from mapped except all select id,d,purpose,valued,known0 from impact)
       union all (select id,d,purpose,valued,known0 from impact except all select id,d,purpose,valued,known0 from mapped) limit 1""").fetchall(),'交集')
    return dict(raw=facts('select k,count(*) from orig group by k order by k'),
      events=facts("""select count(*),count(from_line),count(lo),countif(names0>1),countif(suffix0),countif(early_change) from transfers"""),
      suffix=facts('select count(*),count(event_line) from baseline'),axis=facts('select mapping,count(*),countif(monthly) from axis group by all order by 1'),
      legs=facts('select purpose,suffix0,count(*),countif(valued),count(distinct id),countif(master_change),countif(early_change) from direct0 group by all order by 1,2'),
      impact=facts('select purpose,count(*),countif(valued),count(distinct event_line),count(distinct event_line) filter(where valued) from mapped group by 1 order by 1'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原始事件','orig','ordinal0'),('全期拆分','transfers','event_line'),('旧同名对照','baseline','id,start0'),('资格时钟','axis','id,d,monthly'),('价格点','direct0','id,d,purpose,dt'),('递推','rolling','id,d'),('用途全键','mapped','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
