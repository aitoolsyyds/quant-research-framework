"""Classify direct security events, counterparty references and symbol reuse at the actual decision session."""
from research_delivery import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,SNAP,save_new,
    connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as PARENT,DEST as SOURCE,prepare)
from research_delivery_check import REPORT as VALID
from nasdaq_cross import FILES,DATES
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'同日身份归属'
REPORT=DEST/'双向事件与历史代码.json'
POLICY=dict(BASE,目标='按实际判定日把日频与月末共享的事件还原到一次证券事件，分开主体变动与对方代码线索。',
 范围='528份模型范围的全部同日身份提示，按证券和判定日分组，保留所有原始观察键。使用已复核的代码有效区间修订。',
 输入='同日线索、双侧事件、D007、D002、主档、已复核历史代码修订及原观察状态。',
 判断规则='直接事件以供应商主键定位，对方代码仅作候选。历史代码不同另行标注。变更前后区间左闭右开。上市与转板可同时发生。',
 输出='逐日事件归属、同日历史代码与观察反查。仅按月度及日频分别反馈输入状态。',
 业务边界='上游历史代码是线索，同码也不能确证主体连续性。未核转入之前的报价适用性。退市日不等于发生收益或可交易。事件日期不代替可知时间。',
 独立验收='从D002、D007源文件重新构建主次代码、日期、场所、观察关联，并查跨身份误配。禁止用后来事件选股。',
 完成条件='每条原事件和观察均保留，事件组与观察可反查，初筛不能作为资格。')
def inputs(db):
    pins=prepare(db)
    def add(p,h):
        check(sha(p)==h,'输入 '+p.name);pins[str(p)]=h
    add(PARENT,'efd88b4e3bd883304bcb870aad0abe4b5a6e0540c0034a214a876e20ce906708')
    add(VALID,'d243263f669e3cfc6f3c176e0aeaf2e7f0dfa0810998e6be68126b4b616f9b60')
    add(SNAP,'de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df')
    for t in ['actions','tickers']:
        p=read(SNAP)[t]['path'];add(Path(p),read(VALID)['source'][p])
    for name,k in [('alerts','同日线索'),('events','事件回查')]:
        p=SOURCE/(k+'.parquet')
        add(p,read(PARENT)['files'][p.name]);db.read_parquet(str(p)).create_view(name)
    ref=FILES/'区间.json';add(ref,'7dce17909be5b07293b6ab1766b9ba027c1f7146ddb389e99cc800a9665f7bde')
    period=FILES/'periods.parquet';add(period,read(ref)['files'][period.name])
    proof=DATES/'边界复核.json';add(proof,'629e4e7c6e98c3387af05d75de0aca1c85afe0c479e62392ed3582601f367ef0')
    for k,h in read(proof)['refs'].items():add(DATES/k,h)
    q=db.execute
    q("""create temp table intervals as select split_part(security_id,':',2)::int id,symbol_hint sym,
           valid_from lo,valid_to hi from read_parquet(?)""",[str(period)])
    for r in read(DATES/'更正.json').values():
        for b,a in zip(r['base'],r['adjusted'],strict=True):
            check(b[:2]==a[:2] and b[0]==r['security'] and b[4:]==a[4:],'修订')
            i=int(a[0].split(':')[1])
            check(q("update intervals set lo=?,hi=? where id=? and sym=? and lo=? and hi=? returning id",
                [a[2],a[3],i,*b[1:4]]).fetchall()==[(i,)],'区间修订')
    return pins
def classify(db):
    q=db.execute
    q("""create temp table candidates as select id,asof_day,symbol,action,other,leg,
       case when leg='direct' then 'OWNER' when action in ('listed','tickerchangefrom','tickerchangeto')
         then 'SYMBOL_REFERENCE' else 'RELATION' end role0
       from events where grp='IDENTITY_REVIEW'""")
    q("""create temp table days as with ev as (select id,asof_day,symbol,
       count(*) n,countif(leg='direct') own,countif(role0='SYMBOL_REFERENCE') refs,
       bool_or(action='listed' and leg='direct') debut,bool_or(action='delisted' and leg='direct') terminal,
       bool_or(action='exchangeto' and leg='direct') transfer,
       bool_or(action='tickerchangeto' and leg='direct') renamed
       from candidates group by 1,2,3),
       venue as (select date,ticker,max(contraname) filter(action='exchangefrom') origin,
         max(contraname) filter(action='exchangeto') target,count(*) sides
         from acts where action in ('exchangeto','exchangefrom') group by 1,2)
       select e.*,i.sym effective_symbol,i.lo,i.hi,m.lo first_price,m.hi last_price,
         v.origin,v.target,v.sides,
         case when own=0 then 'SECONDARY_ONLY' when terminal then 'LAST'
          when debut and transfer then 'FIRST_TRANSFER' when debut then 'FIRST'
          when transfer then 'TRANSFER' when renamed then 'RENAME' else 'OTHER_DIRECT' end kind,
          false eligible
       from ev e join intervals i on e.id=i.id and i.lo<=e.asof_day and e.asof_day<i.hi
       join master m on m.permaticker=e.id and m.ticker=e.symbol and m.price_role='stocks'
       left join venue v on e.symbol=v.ticker and e.asof_day=v.date""")
    q("""create temp table observations as select p.*,r.kind,
         case when r.own>0 then 'DIRECT' when r.symbol!=r.effective_symbol then 'SYMBOL_MISMATCH'
           else 'SECONDARY_REVIEW' end attribution,false eligible from panel p join days r using(id,asof_day)""")
    check(q("""select count(*),count(distinct (id,asof_day)),sum(n),countif(terminal and last_price!=asof_day),
      countif(debut and first_price!=asof_day),countif(transfer and (sides is distinct from 2 or target is distinct from 'NASDAQ')),
      countif(debut and terminal) from days""").fetchall()==[(7291,7291,19562,0,0,0,0)],'身份组')
    check(q("""select count(*),countif(p.id is null or f.id is null or p.known_from is not null)
       from observations p full join (select * from alerts where id_change) f using(id,d,monthly,asof_day,identity_hint)""").fetchall()==[(7949,0)],'逐键')
    return [list(r) for r in q("""select kind,attribution,count(distinct (id,asof_day)),count(*),countif(monthly),
       countif(a_state='PRESENT'),countif(b_state in ('FINITE','PRESENT')) from observations group by 1,2 order by 1,2""").fetchall()]
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=inputs(db);stats=classify(db)
        files=persist(db,Path(tmp),[('事件双侧','candidates','id,asof_day,action,leg,other'),
           ('判定日归属','days','id,asof_day'),('原始观察','observations','monthly,d,id')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['kind','attribution','days','observations','monthly','a_present','b_present'],
           eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'独立回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
