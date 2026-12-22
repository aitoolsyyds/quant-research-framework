"""Independent SQL recheck. Immutable eligibility exceptions for historical diagnostics only."""
from center import O
from study_v31 import M, Path, PINS, read, pin, study, check
from diagnostic_v31 import source
from coverage_v31 import INDEX,MOM,GP,ROC

IMPACT=M/'V3.1研究输入/c86a9dc857cdc13d/GM交易所误纳影响.json'
CASE=M/'V3.1独立收益标签/0412f4a29057dec4/独立复验与端点缺口归因.json'
KEYS=M/'V3.1独立收益标签/c9144971f5071687/逐股观察键.json'
A=O/'02_标准化数据/actions/20261213-r1/manifest.json'
T=O/'02_标准化数据/tickers/20261213-r1/manifest.json'
PINS.update({IMPACT:'63e74bc2d86a96661c1b9070a04a254dd21b12297e10cd6ab60130c0d86b9a09',
    CASE:'c2d78fb7ffa7bb827b149cfe8285ef5c4ba0e12ad49f6600baa9a4414af61e80',
    KEYS:'9e7bc750302169a104a4af4288db91f5af4be7bc2143ca09f5813f4fc0155c23',
    A:'d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254',
    T:'0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8'})


def prepare(db):
    q=db.execute
    source(db,IMPACT,'市场归属敏感性','before0')
    source(db,CASE,'历史资格异议','review')
    for p,alias in [(A,'acts'),(T,'master')]:
        db.read_parquet([pin(Path(f),h) for f,h in read(p)['files'].items()]).create_view(alias)
    check(q("""select date,action,contraname from acts where ticker='GM' and action like 'exchange%' order by 2""").fetchall()==[
       ('2026-11-17','exchangefrom','NYSE'),('2026-11-17','exchangeto','NASDAQ')],'transfer')
    check(q("""select ticker,permaticker from master where "table"='stocks' and ticker='GM'
        and secfilings like '%CIK=0001467858'""").fetchall()==[('GM','193197')],'identity')
    files=[]
    for y in range(2015,2026):
        p=KEYS.parent/str(y)/'分区.json'
        pin(p,read(KEYS)['pins'][str(p)])
        files.append(pin(p.parent/'观察键.parquet',read(p)['files']['观察键.parquet']))
    db.read_parquet(files).create_view('k')
    q("""create temp table patch as select 'SHARADAR:'||sid security_id,r.freq,r.signal_day,k.cutoff,
          r.issue,r.restriction0,r.in_frozen_roster,
          if(r.issue='WRONG_VENUE','D','C') research_grade,
          if(r.issue='WRONG_VENUE','QUARANTINE_NASDAQ_MEMBERSHIP','UNRESOLVED') disposition,
          'HISTORICAL_NASDAQ_2015_2025' purpose,false usable
          from review r left join k on r.freq=k.freq and r.signal_day=k.signal_day and 'SHARADAR:'||sid=k.security_id""")
    check(q("""select count(*),count(distinct (security_id,signal_day,freq)),countif(research_grade='D'),
       countif(in_frozen_roster<>(cutoff is not null) or usable or (research_grade='D' and
         (security_id<>'SHARADAR:193197' or not in_frozen_roster or cutoff::date>=date '2026-11-17')))
       from patch""").fetchall()==[(4825,4825,2898,0)],'risk only')
    check(q("""select count(*) from k where security_id='SHARADAR:193197'""").fetchall()==[(2898,)],'expected')
    q("""create temp table rerun as select signal_day,variant,n0,n1,old_position,replaced,changed_slots,rank_changes
          from before0 where false""")
    pins=read(IMPACT)['pins']
    pin(INDEX,pins[str(INDEX)])
    for yr in range(2015,2026):
        for src,n in [(MOM,'m'),(GP,'g'),(ROC,'s')]:
            paths=[pin(Path(p),pins[p]) for p, in q("select result from read_parquet(?) where source=? and left(month,4)=?",
                [str(INDEX),src,str(yr)]).fetchall()]
            db.read_parquet(paths).create_view(n,replace=True)
        q("""insert into rerun with r as (
          select observation_date::date signal_day,security_id,modeled_roc_pct val,
             max(modeled_roc_pct) filter(where security_id='SHARADAR:193197') over(partition by observation_date) gm
          from s where modeled_roc_pct is not null),
          pos as (select signal_day,count(*) n,
             1+countif(val>gm or (val=gm and security_id<'SHARADAR:193197')) up,
             1+countif(val<gm or (val=gm and security_id<'SHARADAR:193197')) down0
             from r group by 1)
          select signal_day,if(isup,'roc10_trend','roc10_reversal'),n,n-1,if(isup,up,down0) old_rank,
             (old_rank<=20)::int,greatest(0,21-old_rank),n-old_rank from pos cross join (values(true),(false)) v(isup)""")
        q("""insert into rerun with data as (
          select observation_date::date signal_day, security_id,modeled_return x,modeled_ratio y
             from m join g using(security_id,observation_date,cutoff_utc)),
          branches as (select b.*,phase from data b cross join (values (0),(1)) v(phase)
            where phase=0 or security_id<>'SHARADAR:193197'),
          common as (select *,rank() over(partition by signal_day,phase order by x)*2+
            count(*) over(partition by signal_day,phase,x)-1 xm,
            rank() over(partition by signal_day,phase order by y)*2+
            count(*) over(partition by signal_day,phase,y)-1 ym
            from branches where x is not null and y is not null),
          scores as (
            select signal_day,security_id,phase,'momentum_12_1_solo' variant,x value0 from branches where x is not null
            union all select signal_day,security_id,phase,'gross_profit_assets_solo',y from branches where y is not null
            union all select signal_day,security_id,phase,'momentum_12_1',xm from common
            union all select signal_day,security_id,phase,'gross_profit_assets',ym from common
            union all select signal_day,security_id,phase,'equal_weight',xm+ym from common),
          ranks as (select *,row_number() over(partition by signal_day,phase,variant order by value0 desc,security_id) pos from scores)
          select a.signal_day,a.variant,count(*),count(b.pos),max(a.pos) filter(where a.security_id='SHARADAR:193197'),
            countif(b.pos<=20 and a.pos>20),countif(a.pos<=20 and a.pos is distinct from b.pos),
            countif(a.pos<>b.pos) from ranks a left join ranks b on a.security_id=b.security_id and
             a.variant=b.variant and a.signal_day=b.signal_day and b.phase=1 where a.phase=0 group by 1,2""")
    for a,b in [('rerun','before0'),('before0','rerun')]:
        check(not q(f"""select * from (select signal_day,variant,n0,n1,old_position,replaced,changed_slots,rank_changes from {a}
            except all select signal_day,variant,n0,n1,old_position,replaced,changed_slots,rank_changes from {b}) limit 1""").fetchall(),'independent comparison')
    return dict(replayed=list(q('select count(*),sum(replaced),sum(changed_slots) from rerun').fetchall()[0]),
           disputed=[list(r) for r in q('select research_grade,in_frozen_roster,count(*) from patch group by all order by 1,2').fetchall()]),[
           ('限定用途资格修正','patch','freq,signal_day,security_id'),('独立名单影响','rerun','variant,signal_day')]


if __name__=='__main__':
    study(__file__,'交易所归属独验与资格例外','仅对冻结研究期的Nasdaq资格隔离GM，原股价、财报和原证券行不动。其余异议仅待核，表中无记录不代表合格。历史代码、交易所变化仅事后核验，不回填时点。',prepare,'03')
