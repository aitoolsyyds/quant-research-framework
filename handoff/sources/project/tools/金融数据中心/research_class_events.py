"""Diagnose endpoint differences by corporate events or changes to the as-traded bar."""
from research_delivery_check import raw,SNAP
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'价格差异'
REPORT=DEST/'公司行动与实报差异.json'
POLICY=dict(BASE,目标='按同一窗口逐字段解释价格差，区分统一拆股倍数、分红复权精度、实报价变动及补行。',
 输入='旧原行、当前行情、D007原件、两个用途的风险位置。事件日仅取新版新增时段。',
 判断规则='拆股要求整窗精确匹配事件倍率，且未调收盘一致。现金分红用除息日收盘除以该收盘加现金，核每个端点的两次千分位舍入区间，原价与拆股价均须相同。另列零量转正及新增。',
 业务边界='只检查版本差异的一致性，不能独立证明公司行动、主体或实施时钟，不作为训练字段。实报变化不自动认定谁错。',
 输出='原行与事件位置、每个差异窗口的解释和缺口。未变窗口不扩大结论。',
 独立验收='用有理数重放所有差异、核原始位置及交易量、检查同价换码和边界。',
 完成条件='差异位置、窗口与前表逐项一致。所有类别禁止放行。')
def sources(db):
    pins={str(PRICES):'987930e6c110863fa0762708c7934544478912fadf66dce731b6b37975e9780f',
          str(SNAP):'de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df'}
    check(all(sha(Path(p))==h for p,h in pins.items()),'清单')
    pins[read(SNAP)['actions']['path']]='a8f0059843158ede88bacc38823d02f304ebfbc9a378c1be6ef41bb58b1f1a5a'
    src=read(PRICES)['source'];pins[str(STOCKS)]=src[str(STOCKS)]
    index=O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json'
    man=Path(read(index)['price']['path']);old=Path(read(man)['source']['path'])
    for p in [index,man,old]:pins[str(p)]=src[str(p)]
    paths=[k for k in read(STOCKS)['files'] if k in src or '/year=2026/' in k]
    for k in paths:pins[k]=read(STOCKS)['files'][k]
    for k,h in read(PRICES)['files'].items():pins[str(PRICES.parent/k)]=h
    check(all(sha(Path(k))==h for k,h in pins.items()),'源')
    db.read_parquet(str(PRICES.parent/'价格端点.parquet')).create_view('pts')
    db.read_parquet(paths,hive_partitioning=False).create_view('new0')
    q=db.execute
    q("""create temp table target as select * from pts semi join
       (select * from pts where delta not in ('SAME','BOTH_MISSING')) using(id,d,purpose)""")
    q("""create temp table old0 as select file_row_number pos,ticker,date,close,closeadj,closeunadj,volume
       from read_parquet(?,file_row_number=true) where ticker in (select distinct ticker from target)""",[str(old)])
    syms={x[0] for x in q('select distinct ticker from target').fetchall()}
    acts=[(j,a['ticker'],a['date'],a['action'],a['value']) for j,a in enumerate(raw('actions'),2)
       if a['ticker'] in syms and a['date']>='2026-12-01' and a['action'] in ('dividend','split')]
    q('create temp table acts as select unnest(?) line,unnest(?) ticker,unnest(?) day0,unnest(?) kind,unnest(?) amount',[list(x) for x in zip(*acts)])
    return pins
def assess(db):
    q=db.execute
    q("""create temp table bars as select ticker,date,close,closeadj,closeunadj,volume from new0
         where ticker in (select distinct ticker from target)""")
    q("""create temp table results as with base as (
       select t.id,t.d,t.purpose,t.old_state,t.ticker,t.dt,t.flag,t.pos,t.delta,t.px,t.current_px,t.sym,t.admission,
         a.line,a.kind,a.day0,a.amount,ex.close ex_price,o.close old_close,x.close new_close,
         o.closeadj old_adj,x.closeadj new_adj,o.closeunadj old_raw,x.closeunadj new_raw,
         o.volume old_vol,x.volume new_vol,
         if(t.monthly,o.closeadj,o.close)::double is not distinct from t.px and
         if(t.monthly,x.closeadj,x.close)::double is not distinct from t.current_px and
         (t.pos is null or (o.date=t.dt and o.ticker=t.ticker)) raw_ok
       from target t left join old0 o on o.pos=t.pos left join bars x on x.ticker=t.ticker and x.date=t.dt
       left join acts a on a.ticker=t.ticker and t.dt<a.day0
       left join bars ex on ex.ticker=t.ticker and ex.date=a.day0),
       units as (select *,cast(px as decimal(16,3)) p,cast(current_px as decimal(16,3)) pn,
         cast(ex_price as decimal(14,5)) ex,cast(amount as decimal(12,6)) amt from base)
       select * exclude(p,pn,ex,amt),case
        when delta in ('BOTH_MISSING','SAME','ADDED','REMOVED') then delta
        when kind='split' and amt>0 and p::double=px and pn::double=current_px and old_raw=new_raw and pn*amt=p then 'SPLIT_SCALE'
        when kind='dividend' and purpose='MOM12_1' and old_raw=new_raw and old_close=new_close
          and p::double=px and pn::double=current_px and ex>0 and amt>0
          and abs(p*ex-pn*(ex+amt))*2000<=ex+ex+amt then 'CASH_ROUNDING'
        when old_vol::double=0 and new_vol::double>0 and old_raw::double<>new_raw::double then 'ZERO_TO_PRINT'
        else 'REVIEW' end explanation,false eligible from units""")
    check(q("""select count(*),count(distinct(id,d,purpose,flag)),countif(raw_ok is distinct from true),
          countif(delta='CHANGED'),countif(delta='ADDED') from results""").fetchall()==
          [(q('select count(*) from target').fetchall()[0][0],)*2+(0,559,211)],'原行')
    q("""create temp table windows as select id,d,purpose,ticker,old_state,count(*) n,
         countif(delta='CHANGED') changed,countif(delta='ADDED') added,
         case when bool_and(explanation='SPLIT_SCALE') then 'SPLIT_SCALE'
          when bool_and(explanation='CASH_ROUNDING') then 'CASH_ROUNDING'
          when bool_and(explanation in ('ZERO_TO_PRINT','SAME')) then 'ZERO_TO_PRINT'
          when bool_and(explanation in ('ADDED','SAME','BOTH_MISSING')) then 'ADDED'
          else 'REVIEW' end reason,false eligible from results group by all""")
    check(q('select count(*),countif(old_state=\'VALID\') from windows').fetchall()==[(143,35)],'分母')
    return [list(r) for r in q("""select old_state='VALID',reason,count(*),sum(changed),sum(added),
        count(distinct id) from windows group by 1,2 order by 1,2""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=sources(db);stats=assess(db)
        files=persist(db,Path(tmp),[('事件与报价','results','id,d,purpose,flag'),('变化分组','windows','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['valid','reason','windows','changed','added','ids'],
           purpose=['ROC10','MOM12_1'],eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
