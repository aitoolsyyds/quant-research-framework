"""Independent positional aggregation, original weights. Exploratory only, never update scores."""
import math, csv
from pathlib import Path
from tempfile import TemporaryDirectory
from statistics import mean
from returns_v40 import check,guard,M,sha,write,now,read,external_output_lock,METHODS,connect
from verify_returns_v40 import X
from event_legs_v40 import DEST as E,load

CODE=Path(__file__).resolve()
DEST=X/('五榜分层-'+sha(CODE)[:12])
def rows(p):
    with p.open() as f:return list(csv.DictReader(f))

def compare(db,td):
    pins=load(db)
    receipt=E/'复验.json'
    h='62708c2e3de3db7d2a77da623fd8fbc4cdde8b965b0ac7e209d68a7da6c5f75b'
    check(sha(receipt)==h,'event receipt')
    pins[str(receipt)]=h
    for f,digest in read(receipt)['files'].items():check(sha(E/f)==digest,f)
    db.read_csv(str(E/'行业代码复核.csv')).create_view('sic')
    q=db.execute
    # Rebuild from the frozen ranks and raw source closes, not the previous aggregate.
    q("""create temp table raw as select f.lane,f.d,f.sid,f.cm,f.cg,f.eq,f.up_r,f.down_r,p.op1,p.op2,
       p.status='OK' orig,s.sid is not null sic,
       case when f.lane='short' and (p.status='OK' or s.sid is not null) then a.close::double end mid
       from pool f join panel p using(lane,d,sid,ticker,en,ex) left join sic s using(lane,d,sid,ticker)
       left join stocks a on f.ticker=a.ticker and f.en=a.date::date and f.lane='short'""")
    check(q("""select count(*),count(distinct(lane,d,sid)),countif(sic and orig),countif(sic)
         from raw""").fetchall()==[(2490063,2490063,0,201)],'raw counts')
    q("""create temp table grouped as with tall as (
         select lane,d,method,pos,case when orig or sic then (op2-op1)/op1 end ret,
           count(*) over(partition by lane,d,method) n
         from raw unpivot(pos for method in (cm,cg,eq,up_r,down_r)))
         select method,d,1+(5*(pos-1))//n bucket,count(*) expected,count(ret) priced,
           sum(ret)/count(*) contribution from tall group by all""")
    q('copy (select * from grouped order by method,d,bucket) to ? (format csv,header)',[str(td/'逐期五组.csv')])
    q("""copy (select method,bucket,count(*) periods,sum(expected) seats,sum(priced) priced,
      avg(contribution)*100 contribution_pp,avg(priced/expected)*100 coverage_pct
      from grouped group by method,bucket order by method,bucket) to ? (format csv,header)""",[str(td/'五组汇总.csv')])
    periods=rows(E/'逐期核对.csv')
    prev={(r['method'],r['d']):r for r in periods}
    buckets={(r['method'],r['d'],int(r['bucket'])):r for r in rows(td/'逐期五组.csv')}
    check(len(buckets)==16130 and len(prev)==3226,'size')
    unresolved={(r['sid'],r['d']) for r in rows(E/'反转大涨拆解.csv') if r['cmp1']==r['cmp2']=='4'}
    check(len(unresolved)==65,'65')
    split=[]
    stream=q('select * from raw order by lane,d,sid')
    def close(x,y):
        check(abs(x-float(y))<1e-10,(x,y))
    def calc(group):
        lane,dt=group[0][:2]
        d=str(dt)
        n=len(group)
        for col,k in enumerate(METHODS,3):
            if group[0][col] is None:continue
            v=prev.pop((k,d))
            check(n==int(v['base_n']),'denominator')
            ordered=sorted(group,key=lambda x:x[col])
            returns=[]
            day=night=un_day=un_night=0.
            hits=0
            for j,record in enumerate(ordered):
                check(record[col]==j+1,'frozen ranks')
                a,b,original,recode,c=record[8:]
                returns.append((b/a-1) if original or recode else None)
                if lane!='short' or not original:continue
                weight=(.05 if j<20 else 0)-1/n
                leg1=(c/a-1)*weight
                leg2=(b/c-1)*(c/a)*weight
                day+=leg1
                night+=leg2
                if k=='down_r' and (record[2],d) in unresolved:
                    check(j<20 and b/a>=1.5,'attribution')
                    un_day+=leg1
                    un_night+=leg2
                    hits+=1
            for i in range(5):
                part=returns[math.ceil(n*i/5):math.ceil(n*(i+1)/5)]
                known=[r for r in part if r is not None]
                ref=buckets.pop((k,d,i+1))
                check((len(part),len(known))==(int(ref['expected']),int(ref['priced'])) and known,'bucket')
                close(sum(known)/len(part),ref['contribution'])
            diff=sum(vv for vv in returns[:20] if vv is not None)/20-sum(vv for vv in returns if vv is not None)/n
            close(diff,float(v['contribution_diff'])+float(v['sic_delta']))
            if lane=='short':
                close(day,v['day_diff'])
                close(night,v['gap_diff'])
                split.append([k,d,hits,day,night,un_day,un_night,day-un_day,night-un_night])
    group=[]
    while batch:=stream.fetchmany(65536):
        for r in batch:
            if group and r[:2]!=group[0][:2]:
                calc(group)
                group=[]
            group.append(r)
    calc(group)
    check(not buckets and not prev and len(split)==3016 and sum(r[2] for r in split)==65,'full readback')
    with (td/'日内隔夜逐期.csv').open('w',newline='') as f:
        w=csv.writer(f)
        w.writerow('method d missing_reference_jumps day_diff overnight_diff jump_day jump_overnight remainder_day remainder_overnight'.split())
        w.writerows(split)
    annual=[]
    for k in ['up_r','down_r']:
        for y in ['全部',*map(str,range(2015,2021))]:
            sub=[r for r in split if r[0]==k and (y=='全部' or r[1].startswith(y))]
            annual.append([k,y,len(sub),sum(r[2] for r in sub),*[100*mean(r[i] for r in sub) for i in range(3,9)]])
    with (td/'日内隔夜分年.csv').open('w',newline='') as f:
        w=csv.writer(f)
        w.writerow('method year periods missing_reference_jumps day_pp overnight_pp jump_day_pp jump_overnight_pp remainder_day_pp remainder_overnight_pp'.split())
        w.writerows(annual)
    return pins

if __name__=='__main__':
    guard(DEST,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not DEST.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins=compare(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,grade='C',formal=False,
                  note='五组按冻结名次切分，保留行业代码复核后价格分母。日内隔夜沿用初版，按入场开盘分母及原权重分解。事后归因不提供选股规则。',
                  files={p.name:sha(p) for p in td.iterdir()}))
                guard(DEST)
                td.rename(DEST)
        doc=read(DEST/'复验.json')
        check(all(sha(DEST/k)==v for k,v in doc['files'].items()) and
              all(sha(Path(k))==v for k,v in doc['pins'].items()),'readback')
        print(DEST,sha(DEST/'复验.json'))
        for k in METHODS:
            print(k,[round(float(r['contribution_pp']),4) for r in rows(DEST/'五组汇总.csv') if r['method']==k])
        print(rows(DEST/'日内隔夜分年.csv')[7])

