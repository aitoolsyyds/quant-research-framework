"""Reconcile issuer-year gaps by half-open availability windows, and deduplicate follow-up work."""
from early_registration_check import (DOC,SRC,VALID,RESULT,CURRENT,POLICY as BASE,WORK,Path,M,V,load,
    guard,sha,read,connect,check,finish,external_output_lock)
from publication_replay import compare
SCRIPT=Path(__file__)
OUT=WORK/'V2.2早期市场依据'/sha(SCRIPT)[:16]
REPORT=OUT/'缺口与使用范围.json'
PROOF='4ed4b5d343608f1ee4e6bd6eef3da91214831f0a267216ad76671712a5b6bad8'
POLICY=dict(BASE,目标='按独立时钟区间复核全部受理检索。去重早期上市地证据缺口，避免按观察重复抓取。禁止以补齐申报头为由直接放行。',
   输入='完整观察与原始登记，不依赖稀疏命中反推缺口。',
   判断规则='每个主体受理时钟左闭右开。缺主文、缺时间头与无年度申报分开，后登记、共享主体和早于证券区间不得自动归属。',
   输出='按观察年、频率、池内外和原因汇总。主件缺口按申报号及主体反查覆盖分布和受影响起止。无自动下载。')
def bind(db):
    pins={str(SCRIPT):sha(SCRIPT)}
    db.execute("set timezone='UTC'")
    load(db,pins,DOC,SRC,[('观察范围','base0'),('年报和原件索引','annual0')])
    load(db,pins,VALID,PROOF,[('受理序列','points'),('本地观察','observed'),('双解析','checks0')])
    load(db,pins,RESULT,CURRENT,[('单件结论','rows0')],False)
    return pins
def reconcile(q):
    q("""create temp table periods0 as with u as (select cik,received,min(adsh) adsh,count(*) n
         from points group by 1,2)
         select u.*,lead(received) over(partition by cik order by received) until0 from u""")
    q("""create temp table positions as select b.*,p.adsh,p.received,p.n,f.filed,f.form,f.main0,r.outcome,c.confirmed,
          b.cik_size=1 and b.transition='' and b.sym<>'' and f.filed>=b.lo and f.filed<=b.asof_day
          and p.received>=timezone('America/New_York',b.lo::timestamp) and p.n=1 good_key,
          case when b.cik is null then 'NO_CIK' when p.adsh is null then 'NO_ANNUAL' when p.n<>1 then 'SAME_SECOND'
          when f.filed>b.asof_day then 'LATER_FILED' when r.adsh is null then 'NO_PRIMARY'
          when r.hits=0 then 'NO_HEADER' when c.adsh is null then 'INCONCLUSIVE' when c.confirmed='PARSE_REVIEW' then 'PARSE_REVIEW'
          when b.cik_size is distinct from 1 then 'SHARED_ISSUER'
          when f.filed<b.lo or p.received at time zone 'America/New_York'<b.lo::timestamp then 'EARLIER_SEGMENT'
          when b.sym='' or b.transition<>'' then 'SYMBOL_REVIEW'
          when b.exchange0<>'' and b.exchange0<>c.confirmed then 'MARKET_REVIEW'
          else 'ISSUER_ROW_ONLY' end reason
          from base0 b left join periods0 p on b.cik=p.cik and b.cutoff>=p.received and (p.until0 is null or b.cutoff<p.until0)
          left join annual0 f on f.adsh=p.adsh and f.cik=p.cik
          left join rows0 r on r.cik=p.cik and r.adsh=p.adsh
          left join checks0 c on c.cik=p.cik and c.adsh=p.adsh""")
    check(q("""select count(*),count(distinct(id,d,monthly)),countif(adsh is not null and filed is null),
        countif(eligible),countif(received>cutoff) from positions""").fetchone()==(2745933,2745933,0,0,0),'完整区间')
    cols='id,d,monthly,asof_day,cutoff,outside0,cik,adsh,received,form,filed,reason,confirmed,eligible'
    compare(q,'select '+cols+' from observed','select '+cols+' from positions where outcome is not null')
    reasons=[list(r) for r in q("""select reason,countif(not outside0),countif(outside0),countif(not outside0 and monthly)
         from positions group by 1 order by 1""").fetchall()]
    check(reasons==read(VALID)['stats']['reasons'],'缺口一致')
    q("""create temp table annual_counts as select left(d,4) yr,monthly,outside0,reason,count(*) n,
        count(distinct id) securities,count(distinct cik) companies,count(distinct adsh) filings,false eligible
        from positions group by all""")
    q("""create temp table missing as with f as (select cik,adsh,form,filed,received,main0,
        count(*) total0,countif(not outside0) uses0,countif(outside0) extra0,countif(not outside0 and monthly) monthly0,
        countif(not outside0 and good_key) simple0,countif(not outside0 and good_key and monthly) simple_month,
        min(cutoff) first0,max(cutoff) last0,count(distinct id) instruments
        from positions where reason='NO_PRIMARY' group by all)
        select row_number() over(order by simple0 desc,simple_month desc,uses0 desc,extra0 desc,cik,adsh) priority0,
        *,false eligible from f""")
    check(q("select sum(n),sum(n) filter(not outside0) from annual_counts").fetchone()==(2745933,2488664),'分组')
    check(q("select count(distinct(cik,adsh)),count(*),sum(total0),sum(uses0),sum(extra0),sum(simple0) from missing").fetchone()[2:]
          ==(2480178,2260099,220079,1871607),'使用分母')
    return dict(reasons=reasons,missing=[list(r) for r in q("""select uses0>0,count(*),count(distinct adsh),
           count(distinct cik),sum(total0),sum(uses0),sum(extra0),sum(simple0),sum(simple_month)
           from missing group by 1 order by 1""").fetchall()],
        impact=[list(r) for r in q("""select t.n,sum(m.uses0),sum(m.simple0),sum(m.simple_month),count(distinct m.cik)
           from (values (50),(100),(500),(1000),(5000)) t(n) join missing m on m.priority0<=t.n group by 1 order by 1""").fetchall()])
def run():
    guard(OUT,6<<30)
    with connect() as db:
        pins=bind(db)
        stats=reconcile(db.execute)
        finish(db,OUT,REPORT,[('分年范围','annual_counts','yr,monthly,outside0,reason'),('主件缺口','missing','priority0')],pins,stats,POLICY)
if __name__=='__main__':
    with external_output_lock(M/'早期上市资料.lock'):run()
