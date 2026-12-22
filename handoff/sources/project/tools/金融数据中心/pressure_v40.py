"""Pre-existing venue branch, membership turnover stress and execution evidence. No re-selection."""
from collections import Counter,defaultdict
import csv, math, statistics
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import guard,external_output_lock,M,connect,check,read,write,sha,now,METHODS
from verify_returns_v40 import X
from venue_sensitivity_v321 import OUT as VENUE
CODE=Path(__file__).resolve()
A=X/'席位证据-9aa4feb875d9'
DEST=X/('压力测试-'+sha(CODE)[:12])
def check_files():
    pins={}
    for p,h in [(A/'核对.json','16a5c2e24a841522a75e1fb30b3014ef354d4c9ec81028c4283dcdc148a884fc'),
                (VENUE/'对照.json','2bdda67c085ce4bdd5668340d955e4f811ccbdb9e7c54f2f0b34b4904ede2ed4')]:
        check(sha(p)==h,str(p))
        pins[str(p)]=h
        for name,digest in read(p)['files'].items():check(sha(p.parent/name)==digest,name)
    for p,digest in read(A/'核对.json')['pins'].items():check(sha(Path(p))==digest,p)
    check(not read(VENUE/'对照.json')['returns_read'],'frozen')
    return pins

def calc(db,td):
    q=db.execute
    db.read_parquet(str(A/'全部席位.parquet')).create_view('audit')
    db.read_parquet(str(X/'同池逐股.parquet')).create_view('p')
    db.read_parquet(str(VENUE/'敏感性全池.parquet')).create_view('v')
    db.read_csv(str(X/'逐期对照.csv')).create_view('w')
    q("""create temp table alt as select d::date dt,sid,a,b0,h,l,n_before,n_after,flag
       from v where lane='short' and a is not null and d::date in (select d from w where lane='short')""")
    mismatch=q("""select count(*),countif(a is null or up_r is null or up_r<>a or down_r<>b0),
       countif((flag='VENUE_REVIEW')<>(h is null or l is null)) from alt full join
       (select d as dt,sid,up_r,down_r from p where lane='short' and d in (select dt from alt)) using(dt,sid)""").fetchall()[0]
    check(mismatch[1:]==(0,0),'frozen branch mismatch')
    q("""create temp table branch as select p.d,p.sid,p.ticker,p.up_r,p.down_r,price_r,
        if(alt.sid is null,up_r,h) new_up,if(alt.sid is null,down_r,l) new_down,
        coalesce(flag='VENUE_REVIEW',false) review
        from p left join alt on p.sid=alt.sid and p.d=alt.dt where lane='short'""")
    q("""create temp table changed as select d,method, count(*) n,countif(not review) new_n,
      countif(previous<=20 and review) withdrawn,countif(position1<=20 and previous>20) incoming,
      countif(previous<=20 and price_r is null) old_missing,countif(position1<=20 and price_r is null) new_missing,
      sum(price_r) filter(where previous<=20)/20 -sum(price_r)/count(*) old_gap,
      sum(price_r) filter(where position1<=20)/20-sum(price_r) filter(where not review)/countif(not review) new_gap,
      countif(position1<=20) new_seats from branch,
      lateral (values ('up_r',up_r,new_up),('down_r',down_r,new_down)) x(method,previous,position1)
      group by 1,2""")
    check(q("""select count(*),countif(new_seats<>20 or incoming<>withdrawn or abs(old_gap-contribution_diff)>1e-11
          or new_gap is null) from changed join w using(d,method)""").fetchall()==[(3016,0)],'venue replay')
    q("copy (select * from changed order by method,d) to ? (header,format csv)",[str(td/'场所情景逐日.csv')])
    cases=q("""select method,sum(withdrawn),sum(old_missing),sum(new_missing),avg(old_gap),avg(new_gap)
       from changed group by 1 order by 1""").fetchall()
    q("""create temp table changes as with chain as (
     select lane,d,sid,lag(d) over(partition by lane,sid order by d) prior from p),
     dates as (select lane,d,lag(d) over(partition by lane order by d) prev from (select distinct lane,d from p))
     select lane,d,count(*) n,countif(prior=prev) shared from chain join dates using(lane,d) group by lane,d""")
    q("""create temp table cost as with chain as (
     select method,d,sid,lag(d) over(partition by method,sid order by d) prior from audit),
     starts as (select method,d,lag(d) over(partition by method order by d) prev from w),
     swaps as (select method,d,countif(prior=prev) carried from chain join starts using(method,d) group by 1,2),
     details as (select w.method,w.d,w.seq,w.periods_n,swaps.carried,c.n,c.shared,w.contribution_diff,
          lag(c.n) over(partition by w.method order by w.d) old_n
       from w join swaps using(method,d) join changes c using(lane,d))
     select *,if(seq=1,1.,2*(1-carried/20.))+if(seq=periods_n,1.,0.) membership_gross,
       if(seq=1,1.,2*(1-shared/greatest(n,old_n)))+if(seq=periods_n,1.,0.) benchmark_gross
     from details""")
    q("copy (select * from cost order by method,d) to ? (header,format csv)",[str(td/'逐期名单换手.csv')])
    costs=q("""select method,avg(contribution_diff),avg(membership_gross),avg(benchmark_gross)
               from cost group by method order by method""").fetchall()
    rows=[]
    for k,spread,turn,bm in costs:
        rows.append([k,spread,turn,bm,spread/(turn-bm)*10000 if spread>0 and turn>bm else None]+
                    [spread-(turn-bm)*bps/10000 for bps in (0,5,10,20,25,50)])
    with (td/'单边成本压力.csv').open('w',newline='') as f:
        w=csv.writer(f)
        w.writerow(['method','known_diff','top_gross','base_gross','proxy_zero_bps','0bps','5bps','10bps','20bps','25bps','50bps'])
        w.writerows(rows)
    return dict(link=mismatch,venue=cases,pressures=rows)

def independent(td,doc):
    # Replay exact membership changes with sets rather than the SQL lag expressions.
    members=defaultdict(dict)
    with (X/'前20逐股.csv').open() as f:
        for a in csv.DictReader(f):members[a['method']].setdefault(a['d'],set()).add(a['sid'])
    with (td/'逐期名单换手.csv').open() as f:
        for a in csv.DictReader(f):
            group=members[a['method']]
            if a['seq']=='1':prev=set()
            day=group[a['d']]
            gross=(len(day^prev)+(20 if a['seq']==a['periods_n'] else 0))/20
            check(abs(float(a['membership_gross'])-gross)<1e-11,'membership')
            prev=day
    with (A/'大涨88.csv').open() as f:
        jm=list(csv.DictReader(f))
    check(len(jm)==88 and len(set((r['sid'],r['d']) for r in jm))==88,'jump counts')
    for a in jm:
        a1,b1,a2,b2=[float(a[k]) for k in ('ca','ua','cb','ub')]
        check(abs((b1*a2)/(b2*a1)-1)<.01 and not a['held_actions'],'scale')
        check(abs(float(a['op2'])/float(a['op1'])-1-float(a['price_r']))<1e-12,'opening')
    unmatched=[a for a in jm if a['cmp1']==a['cmp2']=='4']
    check(len(unmatched)==65,'refs')
    frag=math.fsum((.05-1/int(a['scored_n']))*float(a['price_r']) for a in unmatched)/1508
    check(abs(frag-read(A/'核对.json')['jumps'][1]['diff'])<1e-12,'attribution')
    doc['unmatched_contribution']=frag
    doc['impact_stats']={'no_open_confirmation':len(unmatched),'low_liquidity_5k':sum(a['bars']=='20' and float(a['adv20'])<500000 for a in jm),
                     'no_history20':sum(a['bars']!='20' for a in jm),'under1_raw_close':sum(float(a['ua'])<1 for a in jm)}

def main():
    guard(DEST,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        pins=check_files()
        if not DEST.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                doc=calc(db,td)
                independent(td,doc)
                print(doc)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(doc,pins=pins,grade='C',formal=False,created=now(),files={p.name:sha(p) for p in td.iterdir()}))
                guard(DEST)
                td.rename(DEST)
        check(all(sha(DEST/k)==v for k,v in read(DEST/'复验.json')['files'].items()),'verify')
        print(DEST,sha(DEST/'复验.json'))
if __name__=='__main__':main()
