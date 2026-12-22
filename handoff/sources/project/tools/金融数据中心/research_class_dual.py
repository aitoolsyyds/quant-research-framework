"""Expand two-sided same-session controls beyond the original pre-separation interval."""
from research_same_day import inputs
from research_class_audit import REPORT as AUDIT
from research_unit_chain import REPORT as CHAIN
from kibot_reference import inventory,BRANCH,LEDGER
import csv,gzip
from research_span import CAL
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'双代码共存'
REPORT=DEST/'分离后双侧同日复核.json'
POLICY=dict(BASE,目标='扩大核对已记录单位分离、另一永久标识继续使用原代码的全部历史区间。查分离后普通股报价与另一个证券重叠。',
 范围='2014至2025交易日内D007有配对的记录。对分离前已经发现的HVMC案例保留原回执，分离后独立扫描。不可推及无配对、境外或未覆盖日期。',
 判断规则='按两个永久标识、同一有效日和存续历史代码对照。未调收盘及量相等列示，另核可比的开高低。零量、同一发行人不确定和任一侧无行情分别标记。只将独立交易日参考与同码版本相连。',
 输入='冻结交易日、历史代码、迁移事件和股票分区、已取得的Kibot两个代码原始日线。',
 业务边界='同日同价不能自动定错。两者发生量价冲突只提示核验。不能因未查到独立来源缩小覆盖。',
 输出='配对区间、每日两侧状态和疑点可定位的原始行，保留对照缺口。不产生因子值。',
 独立验收='用独立日历枚举与原始字段核对同日双侧、报价缺口和异常簇，检查拆分边界和QUMS反例。',
 完成条件='逐配对对账与复读，冲突证据与正式用途分开。')
def init(db):
    pins=inputs(db);q=db.execute
    def add(p,h):
        check(sha(p)==h,'上游 '+p.name);pins[str(p)]=h
    add(CHAIN,'50a5686a43384e22231ae065a7a318b31027d31277bbf90256bf1db86a5edc75')
    add(AUDIT,'13f31cd64ffb551d808db60c7d74066db226bd84b14a7d2cf3af838c4e544868')
    add(PRICES,'987930e6c110863fa0762708c7934544478912fadf66dce731b6b37975e9780f')
    src=read(PRICES)['source']
    add(CAL,src[str(CAL)]);add(STOCKS,src[str(STOCKS)])
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f) if '2014'<=r['session_date'][:4]<='2025']
    check(len(days)==3018,'交易日')
    q("create temp table trading as select unnest(?) dt",[days])
    p=CHAIN.parent/'迁移线索.parquet';add(p,read(CHAIN)['files'][p.name])
    db.read_parquet(str(p)).create_view('moves')
    files=[p for p in read(STOCKS)['files'] if p in src]
    for p in files:add(Path(p),src[p])
    db.read_parquet(files,hive_partitioning=False).create_view('quotes')
    q("""create temp table pairs as select t.id,t.ticker,t.d,t.source_line,t.cik,t.new_sym,t.prior_sym,t.other_id,
        t.other_end,t.other_cik,m.ticker unit_ticker,t.cik=t.other_cik and coalesce(t.cik,'')<>'' same_issuer,false eligible
        from moves t join master m on m.permaticker=t.other_id where t.status='DOCUMENTED'
        and t.d<='2025-12-31' and t.other_end>'2014-01-01'""")
    check(q("select count(*),count(distinct source_line) from pairs").fetchall()==[(1040,1040)],'配对')
    q("""create temp table axis as select p.*,t.dt,i.sym hist
        from pairs p join trading t on t.dt>=p.d and t.dt<p.other_end
        left join intervals i on i.id=p.id and i.lo<=t.dt and t.dt<i.hi""")
    check(not q('select 1 from axis group by source_line,dt having count(*)>1 limit 1').fetchall(),'代码')
    q("""create temp table bars as select ticker,date dt,closeunadj::decimal(26,10) px,volume::decimal(26,6) vol,
         case when close=closeunadj then open::decimal(26,10) end op,
         case when close=closeunadj then high::decimal(26,10) end hi,
         case when close=closeunadj then low::decimal(26,10) end lo
         from quotes where ticker in (select ticker from pairs union select unit_ticker from pairs)""")
    add(LEDGER.resolve(),'06ee711db31fe0a994f56f97667ec43d742f1f45dbbcc95875a9566c0ce86f2a')
    inv=inventory()['raw']
    q("""create temp table tape(sym varchar,dt varchar,line int,op decimal(26,10),hi decimal(26,10),
        lo decimal(26,10),px decimal(26,10),vol decimal(26,6))""")
    block=[]
    def send():
        if block:q('insert into tape select '+','.join(['unnest(?)']*8),[list(s) for s in zip(*block)]);block.clear()
    for sym,first,last in q("""select s,min(dt),max(dt) from (select unnest([hist,prior_sym]) s,dt from axis)
        group by s order by s""").fetchall():
        if sym not in inv:continue
        p=(BRANCH/'raw/kibot/raw'/(sym+'.csv')).resolve();add(p,inv[sym]['sha256'])
        with p.open() as f:
            for n,(d,op,h,l,c,v) in enumerate(csv.reader(f),1):
                dt=d[6:]+'-'+d[:2]+'-'+d[3:5]
                if first<=dt<=last:block.append((sym,dt,n,op,h,l,c,v))
        if len(block)>40000:send()
    send()
    return pins
def assess(db):
    q=db.execute
    q("""create temp table daily as with joined as (
        select a.source_line,a.id,a.other_id,a.dt,a.hist,a.prior_sym,a.same_issuer,
          b.px,b.vol,u.px ux,u.vol uv,s.px sx,s.vol sv,s.line sl,k.px kx,k.vol kv,k.line kl,
          b.px=u.px and b.vol=u.vol same_bar,
          b.px=u.px and b.vol=u.vol and b.op=u.op and b.hi=u.hi and b.lo=u.lo same_ohlcv,
          b.px=s.px and b.vol=s.vol share_match,b.px=k.px and b.vol=k.vol unit_match,
          s.vol>0 and k.vol>0 and s.px>0 and k.px>0 and s.px<>k.px and
           s.hi>=greatest(s.op,s.px) and s.lo<=least(s.op,s.px) and s.lo>0 and
           k.hi>=greatest(k.op,k.px) and k.lo<=least(k.op,k.px) and k.lo>0 dual
        from axis a left join bars b on b.ticker=a.ticker and b.dt=a.dt
        left join bars u on u.ticker=a.unit_ticker and u.dt=a.dt
        left join tape s on s.sym=a.hist and s.dt=a.dt
        left join tape k on k.sym=a.prior_sym and k.dt=a.dt)
      select *,case when same_issuer is not true or hist is null or hist=prior_sym then 'IDENTITY'
        when px is null or ux is null then 'ONE_OR_BOTH_ABSENT'
        when vol<=0 or uv<=0 then 'NO_TRADE_SIDE'
        when dual and unit_match then 'UNIT_MATCH'
        when dual and share_match then 'SHARE_MATCH'
        when dual and same_bar then 'DUPLICATE_WITH_DUAL'
        when same_bar then 'DUPLICATE'
        when dual then 'OTHER_DUAL'
        else 'OTHER' end outcome,false eligible from joined""")
    check(q("""select count(*)=count(distinct(source_line,dt)) and count(*)=(select count(*) from axis),
       countif(id=644951 and dt='2025-09-30' and outcome='DUPLICATE_WITH_DUAL') from daily""").fetchall()==[(True,1)],'双侧')
    return [list(r) for r in q("""select outcome,count(*),count(distinct source_line),countif(same_ohlcv),
         countif(same_bar) from daily group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('配对范围','pairs','source_line'),('并存行情','daily','source_line,dt')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
