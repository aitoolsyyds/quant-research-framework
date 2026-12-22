"""Independent count and join audit using the pre-change panels and the calendar, without outcome data."""
from pathlib import Path
from collections import Counter,defaultdict
from tempfile import TemporaryDirectory
from center import M,sha,read,check,guard,write,external_output_lock
from trial_v32 import task_check,record,bind,csvfile
from normalize import connect
from outcome_scope_v321 import OUT,REPORT,QUEUE,CAL,CHANGE,LAST,GATE
from history_members_v321 import RANKS
from verify_listing_hold_v321 import tab
from show_issuer_history_v321 import PANEL,RESULT
from primary_venue_v321 import REPORT as VOLUME
from label_evidence_v32 import TICK
from evidence import save_new
CODE=Path(__file__).resolve()
AUDIT=OUT/('独验-'+sha(CODE)[:12]+'.json')
def load(db,pins):
    bind(REPORT,'e90824581b19a4a2e4df361bcf7b50034626a494473386802ed1aba8c09c1735',pins)
    for f,h in read(REPORT)['pins'].items():check(sha(Path(f))==h,'source')
    for f,h in read(REPORT)['files'].items():bind(OUT/f,h,pins)
    for p in (RESULT,RANKS,PANEL):bind(p,read(QUEUE)['pins'][str(p)],pins)
    bind(VOLUME,'330b18b606c3ae4de992bb6e9987f81f0283b53868d9e91aeb9a45abb6405bd7',pins)
    bind(TICK,'0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8',pins)
    def f(p,n):return bind(p.parent/n,read(p)['files'][n],pins)
    db.read_parquet([bind(Path(n),h,pins) for n,h in read(TICK)['files'].items()]).create_view('ticks')
    db.read_csv(f(VOLUME,'主期限前20证券日.csv')).create_view('prior0')
    db.read_parquet(f(CAL,'观察起止时间.parquet')).create_view('cal')
    db.read_parquet(f(RESULT,'patch.parquet')).create_view('patch')
    db.read_parquet([f(PANEL,str(y)+'每日.parquet') for y in range(2015,2026)]).create_view('daily')
    db.read_parquet([f(m,'重排全池.parquet') for m in (CHANGE,LAST)]).create_view('updates')
    db.read_parquet(f(RANKS,'月末全榜.parquet')).create_view('annual')
    db.read_parquet(str(OUT/'逐期资格检查.parquet')).create_view('grid')
    db.read_csv(str(OUT/'主期限合并核对.csv')).create_view('jobs')
    q=db.execute
    q("set timezone='America/New_York'")
    q("""create temp view final_daily as with p as (select d,sid,ticker_hint,up_rank,down_rank from patch where freq='short'),
       original as (select d,sid,ticker_hint,up_rank,down_rank from daily anti join p using(d) union all select * from p)
       select * from original anti join updates using(d) union all select d,sid,ticker_hint,rise,fall from updates""")
    q("""create temp table halted(sid varchar,dt date)""")
    q("""insert into halted values ('SHARADAR:197536','2018-08-17'),('SHARADAR:198795','2019-10-10'),
          ('SHARADAR:194273','2022-04-04'),('SHARADAR:632671','2022-08-11'),('SHARADAR:198106','2024-07-02')""")
    check(not q("select * from cal join halted on dt in(entry::date,endpoint::date) where freq='long'").fetchall(),'monthly')
    expected=Counter()
    for day,h,sid,dt,u,d in q("""select c.signal_day,horizon,b.sid,dt,up_rank,down_rank from cal c
          join halted z on z.dt in (c.entry::date,c.endpoint::date) and freq='short'
          join final_daily b on b.d::date=c.signal_day and b.sid=z.sid where b.up_rank is not null""").fetchall():
        for k,r in [('up',u),('down',d)]:expected[str(day),str(h),sid[9:],str(dt),k,str(r)]+=1
    actual=Counter(tuple(r[k] for k in 'signal_day horizon sid dt branch rnk'.split()) for r in tab(OUT/'已知停牌关联.csv'))
    check(expected==actual and len(expected)==64,'stops')
    return len(expected)
def audit(db):
    q=db.execute
    lines=defaultdict(list)
    check(q('select count(*),count(distinct(branch,signal_day,horizon)) from grid').fetchall()==[(23712,23712)],'grid')
    for r in tab(CHANGE.parent/'逐窗核对.csv'):
        if r['ver']=='原年季混合':continue
        lines[r['branch'],r['horizon'],r['cohort']].append(r)
    halted=Counter()
    for a in tab(OUT/'已知停牌关联.csv'):
        k=a['signal_day'],a['horizon'],a['branch']
        halted[k,'']+=1
        if int(a['rnk'])<=20:halted[k,'top_']+=1
    checks=tab(OUT/'五法分期.csv')
    check(len(checks)==len(lines)==60 and tab(OUT/'主期限比较.csv')==[r for r in checks if r['期限']=='1' and r['样本段']=='比较'],'summary')
    for row in checks:
        v,h,c=row['版本'],row['期限'],row['样本段']
        b=dict(momentum_12_1='cm',gross_profit_assets='cg',equal_weight='eq',roc10_trend='up',roc10_reversal='down')[v]
        rows=lines.pop((b,h,{'开发':'development','比较':'comparison','回顾':'retrospective'}[c]))
        cnt=Counter(r['reason'] for r in rows)
        base=front=clear=diff=ev=0
        obs=[0]*8
        for r in rows:
            if r['reason']!='IN_PERIOD':continue
            k=r['signal_day'],h,b
            def value(s):return int(float(r[s]))
            def flagged(p):return any(value(p+field) for field in ('missing','zero_volume','bad_open','bad_volume')) or halted[k,p]>0
            base+=flagged('')
            front+=flagged('top_')
            clear+=not(flagged('') or value('large_diff') or value('has_end_event'))
            diff+=value('large_diff')>0
            ev+=value('has_end_event')>0
            for i,x in enumerate([value(n) for n in ['scored','seats','missing','top_missing','zero_volume','top_zero_volume']]+[halted[k,''],halted[k,'top_']]):obs[i]+=x
        count=cnt['IN_PERIOD']
        expect=[len(rows),cnt['CROSS_BOUNDARY'],cnt['NO_CALENDAR'],cnt['RETROSPECTIVE_ONLY'],count,front,base,base-front,count-base,diff,ev,*obs,clear,0]
        check([int(v or 0) for v in list(row.values())[5:]]==expect,'matrix')
    check(not lines,'matrix coverage')
    data=q("""select j.sid,ticker,split_part(secfilings,'CIK=',2),count(*) as n,count(p.日期),countif(p.交易所与历史代码线索 like '%未知%')
      from jobs j join ticks on sid=permaticker::int and "table"='stocks'
      left join prior0 p on j.sid=p.永久编号 and j.dt=p.日期 where in_top and zero0 group by all order by n desc,j.sid""").fetchall()
    check(len(data)==79 and sum(r[3] for r in data)==302 and sum(r[4] for r in data)==300,'zero scope')
    return [list(r) for r in data]
if __name__=='__main__':
    guard(OUT)
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        pins={}
        n=load(db,pins)
        data=audit(db)
        proof=dict(program=sha(CODE),pins=pins,windows=23712,rows=60,halt_cases=n,zero_keys=data,
           zero_cols=['sid','ticker_hint','cik','top_days','prior_checks','unknown_venue_hint'],
           returns_read=False,labels_released=0,formal=False,scope='复核前20与同池基础缺口。独立对日历及排名匹配五个受限证券日的全部入场与退出角色。')
        save_new(AUDIT,proof)
        check(read(AUDIT)==proof,'audit')
        record('04',AUDIT)
        print(AUDIT,sha(AUDIT),data[:3])
