"""Read historic open and close as separate fields for coexisting symbols. No labels or selections here."""
from research_class_dual import REPORT as PREV,CHAIN,BRANCH,LEDGER,inventory,inputs,CAL,csv,gzip
from research_class_audit import REPORT as AUDIT
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'并存开收盘'
REPORT=DEST/'分离前后字段比对.json'
POLICY=dict(BASE,目标='按字段区分单位证券与分离主证券的盘初和盘末冲突。兼顾跨年观察期的配对。只对照已下载资料。',
 范围='原2014至2025年并存交易轴，延至2026年2月3日。额外纳入独立复核已查到的分离前双侧实报日期，单列不重复。',
 输入='D007配对、冻结主档和历史代码、当前股票、交易历与两种历史代码的Kibot未调日线及HVMC前序证据。',
 判断规则='同日均有正量和有效报价。只按未调收盘比较收盘。开盘按拆股口径与未调收盘相同时才对照未调开盘，不把价格倍率推及另一字段。同值、仅对手匹配、两侧均未匹配与无证据分开。',
 输出='每个配对交易日双侧的开收盘比较、行号与证据缺口。不得外推身份连续或交易资格。只供复核。',
 业务边界='交易量与同日代码只提供佐证。无量、后续变动及一侧缺少数据不自动判另一方错误。不能用收盘标记取代开盘对照。',
 独立验收='旧区间逐位置核对、跨年交易日历重建。独立来源两种证券原行按字段复读；含同价、错侧、缺证、分离前后、时钟边界对照。',
 完成条件='全部并存日期对应唯一行，前后日期分开，区间与日历对账，所有提示均不授予发布资格。')
def init(db):
    q=db.execute;pins=inputs(db)
    def add(p,h):
        check(sha(p)==h,'来源 '+p.name);pins[str(p)]=h
    add(PREV,'150e1afe53055a3a9a5e668e2f0c13d49d5b88c199f21d74cb7bef847780e7ee')
    add(AUDIT,'13f31cd64ffb551d808db60c7d74066db226bd84b14a7d2cf3af838c4e544868')
    add(CHAIN,read(PREV)['source'][str(CHAIN)])
    add(STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f')
    for r,n,t in [(PREV,'并存行情','old_days'),(AUDIT,'双侧行情','early'),(CHAIN,'迁移线索','moves')]:
        f=r.parent/(n+'.parquet');add(f,read(r)['files'][f.name]);db.read_parquet(str(f)).create_view(t)
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f) if '2014'<=r['session_date']<='2026-02-03']
    check(days[-1]=='2026-02-03' and days[3017]=='2025-12-31' and days==sorted(set(days)),'交易历')
    q('create temp table cal as select unnest(?) dt,unnest(?) ix',[days,list(range(len(days)))])
    q("""create temp table pairs as select t.id,t.ticker,t.d,t.source_line,t.cik,t.new_sym,t.prior_sym,t.other_id,
        t.other_end,t.other_cik,m.ticker unit_ticker,coalesce(t.cik=t.other_cik and t.cik<>'',false) same_issuer
        from moves t join master m on m.permaticker=t.other_id where t.status='DOCUMENTED'
        and t.d<='2026-02-03' and t.other_end>'2014-01-01'""")
    check(q("select count(*),count(distinct source_line) from pairs").fetchall()==[(1059,1059)],'配对数')
    q("""create temp table axis as select p.*,c.dt,i.sym hist,false early_day from pairs p
        join cal c on c.dt>=p.d and c.dt<p.other_end left join intervals i on i.id=p.id and i.lo<=c.dt and c.dt<i.hi
        union all select p.*,e.dt,p.new_sym,true from pairs p join early e on e.id=p.id
        and e.dt<p.d and e.finding='DUAL_UNIT' and e.ticker=p.new_sym""")
    check(q("""select count(*)=count(distinct(source_line,dt)),countif(early_day) from axis""").fetchall()==[(True,1)],'分离前')
    files=[k for k in read(STOCKS)['files'] if any('/year='+str(y)+'/' in k for y in range(2014,2027))]
    for f in files:add(Path(f),read(STOCKS)['files'][f])
    db.read_parquet(files,hive_partitioning=False).create_view('quotes')
    q("""create temp table bars as select ticker,date dt,closeunadj::decimal(26,10) px,volume::decimal(26,6) vol,
         case when close::decimal(26,10)=closeunadj::decimal(26,10) then open::decimal(26,10) end op,
         low::decimal(26,10)>0 and low::decimal(26,10)<=least(open::decimal(26,10),close::decimal(26,10))
          and high::decimal(26,10)>=greatest(open::decimal(26,10),close::decimal(26,10)) good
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
    q("""create temp table goodref as select *,vol>0 and px>0 and lo>0 and lo<=least(op,px) and hi>=greatest(op,px) ok from tape""")
    q("""create temp table joined as select a.source_line,a.dt,a.id,a.other_id,a.hist,a.prior_sym,a.early_day,
      a.same_issuer and a.hist is not null and a.hist<>a.prior_sym identity_ok,
      b.op,b.px,b.vol,b.good,u.op uo,u.px ux,u.vol uv,u.good ug,
      s.line sl,s.op so,s.px sx,s.vol sv,k.line kl,k.op ko,k.px kx,k.vol kv,coalesce(s.ok and k.ok,false) dual_ref,
      old.outcome,old.source_line old_src
      from axis a left join bars b on b.ticker=a.ticker and b.dt=a.dt
      left join bars u on u.ticker=a.unit_ticker and u.dt=a.dt and not a.early_day
      left join goodref s on s.sym=a.hist and s.dt=a.dt left join goodref k on k.sym=a.prior_sym and k.dt=a.dt
      left join old_days old on a.source_line=old.source_line and a.dt=old.dt""")
    check(q("""select count(*)=count(distinct(source_line,dt)),count(old_src),countif(not early_day and dt<'2026' and old_src is null)
         from joined""").fetchall()==[(True,418663,0)],'旧轴')
    check(not q("""select 1 from joined a join old_days b using(source_line,dt)
       where (a.id,a.other_id,a.hist,a.px,a.vol,a.ux,a.uv,a.sl,a.kl,a.sx,a.sv,a.kx,a.kv) is distinct from
             (b.id,b.other_id,b.hist,b.px,b.vol,b.ux,b.uv,b.sl,b.kl,b.sx,b.sv,b.kx,b.kv) limit 1""").fetchall(),'旧原行')
    q("""create temp table compared as with sides as (
         select source_line,dt,id,other_id peer,early_day,'MAIN' side0,identity_ok,dual_ref,good,vol,sl,kl,
            hist sym,prior_sym peer_sym,op,px,so own_o,sx own_c,sv own_v,ko alt_o,kx alt_c,kv alt_v,outcome from joined
         union all select source_line,dt,other_id,id,early_day,'UNIT',identity_ok,dual_ref,ug,uv,kl,sl,
           prior_sym,hist,uo,ux,ko,kx,kv,so,sx,sv,outcome from joined where not early_day)
         select *,case when not identity_ok then 'IDENTITY' when px is null then 'ABSENT'
           when vol<=0 then 'NO_TRADE' when good is not true or px<=0 then 'OHLC'
           when not dual_ref then 'REFERENCE_GAP' else 'COMPARABLE' end basis from sides""")
    def status(field,tag):
        return f"""case when basis<>'COMPARABLE' then basis when {field} is null then 'SCALE_REVIEW'
           when own_{tag}=alt_{tag} and {field}=own_{tag} then 'SAME_BOTH'
           when {field}=own_{tag} then 'OWN'
           when {field}=alt_{tag} then 'PEER'
           when own_{tag}=alt_{tag} then 'BOTH_DIFFER' else 'NEITHER' end"""
    q(f"""create temp table detail as select *,{status('op','o')} open_match,{status('px','c')} close_match,
          false eligible from compared""")
    check(not q("select 1 from detail group by source_line,dt,side0 having count(*)<>1 limit 1").fetchall(),'重复')
    return dict(pairs=1059,axis=list(q("select count(*),countif(dt>='2026'),countif(early_day) from axis").fetchall()[0]),
      side=[list(r) for r in q("""select side0,count(*),countif(dual_ref),countif(basis='COMPARABLE'),
        countif(open_match='PEER'),countif(close_match='PEER'),countif(open_match='PEER' and close_match='PEER'),
        countif(open_match='PEER' and close_match='OWN') from detail group by 1 order by 1""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('配对','pairs','source_line'),('两侧价格','detail','source_line,dt,side0')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
