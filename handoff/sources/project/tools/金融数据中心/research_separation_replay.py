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
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
from research_separation_label import REPORT as OUTCOMES,init as prior,AX,CAL,csv,gzip,sources,POST
from research_separation_audit import W,BRANCH
from collections import defaultdict
from bisect import bisect_left
DEST=OUT/'原开盘与时钟独立复核'
REPORT=DEST/'原始行及双时钟验收.json'
POLICY=dict(BASE,目标='核实旧观察实际涉及的开盘日与原始双报价，区分证券、观察及事件，排除日历误配。',
 范围='全部受影响编号、原资格复核、双开盘、旧时点和原收益观察交集。含双价、变动和无变动对照。',
 输入='原始行号、两类日线文件、旧价格底表、交易日历、全量标签计划及历史池。',
 判断规则='以日期倒查证券的所有影响区间，逐一比对时间角色。原件按行取价并独立判别。逐键双向比较。',
 容差='日期、开盘价、日线正量、证券代码、原位置精确。不能换算的保留。',
 业务边界='日期重合仅供核实，不能由收盘匹配推测开盘，更不能从受影响观察反推选股。未设日频退出。',
 输出='双行情逐键原文定位、实际与假设观察端点分组、时钟验收。',
 核验依据='原始日线行、未转成浮点的价格和日历，对照受理时间，不确认真实到达。',
 独立验收='逐股二分检索与直接日历位移分别验证区间、每个交易日角色和时间，重查原始数值。')
def init(db):
    pins=prior(db);q=db.execute
    sources(db,pins,[(OUTCOMES,'314622e68fe0fb935b30fc66e31a688627fad40c27d9b13a1acf723baa50d38b',
       [('日期交集','hits'),('复验并集','queue0'),('双开盘','pair0')])])
    def pin(p,h):
        pins[str(p)]=sha(p);check(pins[str(p)]==h,p.name);return p
    ref=read(POST)['source'];w=read(W)['source']
    ix=O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json'
    mp=Path(read(pin(ix,w[str(ix)]))['price']['path']);p=Path(read(pin(mp,w[str(mp)]))['source']['path'])
    pin(p,w[str(p)])
    q("""create temp table raw0 as select file_row_number pos,ticker,date::varchar dt,open::varchar op,close::varchar cl,
       closeunadj::varchar rawc from read_parquet(?,file_row_number=true) where file_row_number in (select pos from pair0)""",[str(p)])
    cache=defaultdict(dict)
    for s,d,n in q('select share0,dt,share_ref from pair0 union all select unit0,dt,unit_ref from pair0').fetchall():
        cache[s][n]=d
    q('create temp table rawline(sym varchar,dt varchar,line0 int,op varchar,c varchar,vol varchar)')
    for s,a in cache.items():
        p=BRANCH/'raw/kibot/raw'/(s+'.csv')
        with pin(p,ref[str(p)]).open() as f:
            for n,r in enumerate(csv.reader(f),1):
                if n not in a:continue
                dt=a.pop(n)
                check(datetime.strptime(r[0],'%m/%d/%Y').date().isoformat()==dt and len(r)==6 and Decimal(r[5])>0,'日线')
                q('insert into rawline values (?,?,?,?,?,?)',[s,dt,n,r[1],r[4],r[5]])
        check(not a,'漏读')
    return pins

def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table verified as select a.id::int id,a.dt,a.pos,a.original,a.unit0,a.share0,a.share_ref,a.unit_ref,
      r.op,r.cl,r.rawc,s.op share_op,u.op unit_op,s.c share_c,u.c unit_c,a.opens0,a.ohlc_unit,false eligible
      from pair0 a join raw0 r on (a.pos,a.dt,a.original)=(r.pos,r.dt,r.ticker)
      join rawline s on (a.share0,a.dt,a.share_ref)=(s.sym,s.dt,s.line0)
      join rawline u on (a.unit0,a.dt,a.unit_ref)=(u.sym,u.dt,u.line0)""")
    risk=defaultdict(list)
    for i,d,o,c,raw,so,uo,sc,uc,state in q('select id,dt,op,cl,rawc,share_op,unit_op,share_c,unit_c,opens0 from verified').fetchall():
        o,c,raw,so,uo,sc,uc=map(Decimal,(o,c,raw,so,uo,sc,uc))
        check(raw==uc and raw!=sc,'收盘核对')
        expected='UNRESOLVED' if c!=raw or min(o,so,uo)<=0 else {(True,True):'BOTH',(False,True):'UNIT',
           (True,False):'SHARE',(False,False):'NEITHER'}[o==so,o==uo]
        check(expected==state,'开盘核对')
        risk[i].append((d,'DUAL',state))
    check(sum(map(len,risk.values()))==88,'数量')
    for i,d,changed in q('select id::int,dt,changed from alias0').fetchall():
        risk[i].append((d,'RENAME','VOLUME_CHANGED' if changed else 'STABLE'))
    risk[171049].append(('2017-07-13','CHANGE','XELA_AFTER_CLOSE'))
    for v in risk.values():v.sort()
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f)]
    index={d:j for j,d in enumerate(days)}
    def clock(d,m):
        n=index[d]
        return (d if m else days[n+1],days[n+2],days[n+22] if m else None)
    axes={};new=set()
    for i,d,m,e,old,seen,at,cutoff in q('select id,d,monthly,asof_day,old_selected,seen,confirmed,cutoff0 from review0').fetchall():
        check(clock(d,m)[0]==e and seen==bool(at and datetime.fromisoformat(at)<cutoff),'决策日')
        axes[i,d,m]=old
        if not old:new.add((i,d,m))
    truth=set()
    rows0=q('select id,d,monthly from lab where id in (select unnest(?))',[list(risk)]).fetchall()
    for pool,keys in [(True,rows0),(False,new)]:
        for i,d,m in keys:
            a,b,c=clock(d,m);ls=risk.get(i,[])
            for v in ls[bisect_left(ls,(d,)):]:
                t,origin,detail=v
                if t>(c or b):break
                truth.add((i,d,m,a,b,c,pool,t,origin,detail,t==d,t==a,t==b,t==c,bool(c and b<t<c),d<t<b,False))
    got=q('select * from hits').fetchall()
    check(len(truth)==len(got) and truth==set(got),'逐日影响')
    union={x[:3] for x in truth}|set(axes)|set(q('select id,d,monthly from previous0').fetchall())
    union|={(int(i),d,p=='MOM12_1') for i,d,p in q("select id,d,purpose from valid0 where input_state='F'").fetchall()}
    for i,d,m,a,b,c,pool in q('select id,d,monthly,asof_day,entry,exit_day,old_pool from queue0').fetchall():
        union.remove((i,d,m))
        check(clock(d,m)==(a,b,c) and pool==axes.get((i,d,m),True),'并集')
    check(not union,'缺键')
    q("""create temp table positions as select h.id,h.d,h.monthly,h.old_pool,h.dt,h.at_open,h.at_exit,
       v.pos,v.share0,v.unit0,v.opens0,v.ohlc_unit,v.share_ref,v.unit_ref,b.start_identity,b.start_check,b.enter_state,
       b.first_line,false eligible from hits h join verified v using(id,dt)
       left join lab b on (h.id,h.d,h.monthly)=(b.id,b.d,b.monthly)
       where h.origin0='DUAL' and (h.at_open or h.at_exit)""")
    return dict(all_dates=len(rows0),matches=len(truth),keys=len(axes),summary=facts("""select old_pool,opens0,count(*),count(distinct id),
        countif(ohlc_unit),countif(monthly),countif(at_exit) from positions group by all order by 1,2"""),
        unit=facts("select start_identity,start_check,enter_state,count(*) from positions where old_pool and opens0='UNIT' group by all order by 1,2,3"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('独立原行','verified','id,dt'),('原观察定位','positions','id,d,monthly,dt')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
