"""Diagnostic only. Keep original seats even when price/volume evidence disagrees."""
from returns_v40 import O, M, METHODS, inputs, guard, external_output_lock, read, write, sha, check, now, connect
from verify_returns_v40 import X
from pathlib import Path
from collections import Counter,defaultdict
from tempfile import TemporaryDirectory
from datetime import date
import csv,math
CODE=Path(__file__).resolve()
DEST=X/('席位证据-'+sha(CODE)[:12])
REPORT=X/'报告-7441ed6f8311'
ARCHIVE=O/'01_原始数据源/其他已授权验证来源'
HEAD='Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market'
URL='https://cdn.finra.org/equity/regsho/daily/'

def setup(db):
    pins=inputs(db)
    db.fetchall()
    def pin(p,digest):
        check(sha(p)==digest,p)
        pins[str(p)]=digest
    pin(REPORT/'报告.json','0ba2713505c0044b79dba5ffea9fb94968dbd1ca1045a307b1c8a2b70a534455')
    for name,h in read(REPORT/'报告.json')['pins'].items():
        p=Path(name)
        pin(p,h)
        for k,v in read(p)['files'].items():pin(p.parent/k,v)
    big=REPORT/'反转大涨复核.csv'
    pin(big,read(REPORT/'报告.json')['files'][big.name])
    db.read_csv(str(big)).create_view('jumps')
    db.read_csv(str(X/'前20逐股.csv')).create_view('leaders')
    q=db.execute
    q("""create temp table selected as select t.*,w.cutoff::date as lock_day,w.scored_n,
        j.cmp1,j.cmp2,j.sid is not null as jump
        from leaders t join w using(lane,d) left join jumps j using(sid,d,method)""")
    check(q("""select count(*),countif(jump),countif(not (lock_day<en and en<ex)),
        countif(jump is distinct from coalesce(method='down_r' and price_r>=.50,false)) from selected""").fetchall()[0]
        ==(64520,88,0,0),'freeze')
    return pins

def tape(db,pins):
    required=defaultdict(set)
    for tick,d in db.execute('select ticker,en from selected union select ticker,ex from selected').fetchall():
        check(2015<=d.year<=2020,'tape years')
        required[d.strftime('%Y%m%d')].add(tick)
    stats=Counter()
    observations=[]
    for day,syms in sorted(required.items()):
        p=ARCHIVE/('CNMSshvol'+day+'.txt')
        meta=p.with_suffix('.json')
        if not p.exists() or not meta.exists():
            stats['missing_days']+=1
            continue
        obj=read(meta)
        check(obj['url']==URL+p.name and obj['path']==str(p) and sha(p)==obj['sha256'],p)
        pins[str(p)]=obj['sha256']
        pins[str(meta)]=sha(meta)
        with p.open(encoding='ascii') as f:
            lines=f.read().splitlines()
        check(lines[0]==HEAD and lines[-1]==str(len(lines)-2),p)
        stats['files']+=1
        seen={}
        for i,line in enumerate(lines[1:-1],2):
            d,t,s,e,total,market=line.split('|')
            check(day==d and t and t not in seen and market and market!='O',p)
            seen[t]=i
            if t in syms:
                check(all(math.isfinite(float(a)) and float(a)>=0 for a in (s,e,total)),p)
                observations.append((day,t,i,float(total)))
        for t in syms-seen.keys():observations.append((day,t,None,None))
    db.execute("create temp table regs as select strptime(unnest(?),'%Y%m%d')::date as dt,unnest(?) as ticker,unnest(?) as idx,unnest(?) as reported",[list(a) for a in zip(*observations)])
    return stats

def assess(db,td):
    q=db.execute
    q("""create temp table candles as select ticker,date::date dt,open::double op,high::double hi,low::double lo,
       close::double px,closeunadj::double unadj,volume::double vol
       from stocks semi join (select distinct ticker from selected) using(ticker)
       where date between '2015-01-01' and '2020-12-31'""")
    q("""create temp table history as
        with cal as (select distinct date::date dt from stocks),
        calendar20 as (select dt,lag(dt,19) over(order by dt) start_dt from cal),
        keys as (select distinct ticker,lock_day from selected)
        select keys.ticker,lock_day,min(c.dt) first_dt,max(c.dt) last_dt,count(*) bars,
            countif(vol>0) positive_days,avg(px*vol) adv20,median(px*vol) med20
        from keys join calendar20 t on t.dt=keys.lock_day
          join candles c on keys.ticker=c.ticker and c.dt between t.start_dt and t.dt
        group by 1,2""")
    q("""create temp table actions_held as select s.ticker,s.en,s.ex,
       string_agg(distinct a.action,',' order by a.action) held_actions,
       product(try_cast(a.value as double)) filter(where a.action='split') split_mult
       from (select distinct ticker,en,ex from selected) s join actions a on s.ticker=a.ticker
       and a.date::date>s.en and a.date::date<=s.ex group by 1,2,3""")
    q("""create temp table audit as
       with legs as (select s.*,h.first_dt,h.last_dt,h.bars,h.positive_days,h.adv20,h.med20,
          a.px ca,b.px cb,a.unadj ua,b.unadj ub,a.op pa,b.op pb,a.vol va,b.vol vb,
          a.op*a.vol notional_proxy1,b.op*b.vol notional_proxy2,
          a.unadj/nullif(a.px,0) scale1,b.unadj/nullif(b.px,0) scale2,
          a.op*scale1 as implied_entry,b.op*scale2 as implied_exit,
          x.held_actions,x.split_mult,
          r1.dt is not null as has_file1,r2.dt is not null as has_file2,
          r1.idx row1,r2.idx row2,r1.reported reported1,r2.reported reported2
        from selected s left join candles a on s.ticker=a.ticker and s.en=a.dt
          left join candles b on s.ticker=b.ticker and s.ex=b.dt
          left join history h on s.ticker=h.ticker and s.lock_day=h.lock_day
          left join actions_held x on x.ticker=s.ticker and x.en=s.en and x.ex=s.ex
          left join regs r1 on s.ticker=r1.ticker and s.en=r1.dt
          left join regs r2 on s.ticker=r2.ticker and s.ex=r2.dt)
        select *,scale1/nullif(scale2,0)/coalesce(split_mult,1)-1 scale_error,
          case when bars=20 and adv20>0 then 0.01*adv20 end one_pct_adv,
          case when jump then (1.0/20-1.0/scored_n)*price_r/1508 end jump_diff
        from legs""")
    check(q("""select count(*),countif(not (pa is not distinct from op1 and pb is not distinct from op2)),
       countif(last_dt>=en or last_dt>lock_day or bars>20) from audit""").fetchall()[0]==(64520,0,0),'lookahead or join')
    q("copy (select * from audit order by method,d,pos) to ? (format parquet,compression zstd)",[str(td/'全部席位.parquet')])
    for name,test in [('大涨88','jump'),('缺口419',"status<>'OK'")]:
        q(f"copy (select * from audit where {test} order by method,price_r desc,d,pos) to ? (format csv,header)",[str(td/(name+'.csv'))])
    def stats(sql):
        result=q(sql)
        return [dict(zip([f[0] for f in result.description],v)) for v in result.fetchall()]
    summary=stats("""select if(cmp1=4 or cmp2=4,'unmatched','same_code') src,count(*) n,
        countif(held_actions is not null) actions,countif(split_mult is not null) splits,
        countif(abs(scale_error)>.01 or scale_error is null) scale_review,
        max(abs(scale_error)) worst_scale_error,countif(has_file1 and has_file2) both_files,
        countif(reported1>0 and reported2>0) both_reported,
        countif(implied_entry<1) below_dollar,countif(bars=20) full_days,
        countif(one_pct_adv<1000) below_1k,countif(one_pct_adv<5000) below_5k,
        countif(one_pct_adv<10000) below_10k,sum(jump_diff) diff from audit where jump group by 1 order by 1""")
    quality=stats("""select method,count(*) n,countif(abs(scale_error)>.01 and status='OK') scale_review,
       countif(bars=20) full_days,countif(one_pct_adv<5000) below_5k,
       countif(status like '%VOLUME') zero_n,countif((va=0 and reported1>0) or (vb=0 and reported2>0)) conflict,
       countif((va is null and reported1>0) or (vb is null and reported2>0)) absent_reported,
       countif(status='OK' and held_actions like '%dividend%') distributions
       from audit group by 1 order by 1""")
    print(summary,quality,flush=True)
    return summary,quality

def main():
    guard(DEST,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not DEST.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins=setup(db)
                counts=tape(db,pins)
                print(counts,flush=True)
                summary,quality=assess(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'核对.json',dict(scope='develop only, no release',created=now(),pins=pins,
                      finra=counts,jumps=summary,quality=quality,files={f.name:sha(f) for f in td.iterdir()}))
                guard(DEST)
                td.rename(DEST)
        check(all(sha(DEST/k)==v for k,v in read(DEST/'核对.json')['files'].items()),'check files')
        print(DEST,sha(DEST/'核对.json'))
if __name__=='__main__':main()
