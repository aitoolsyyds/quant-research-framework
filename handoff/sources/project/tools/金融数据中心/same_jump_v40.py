"""Reconcile different signal dates against identical economic return windows for ROC reversal."""
from pathlib import Path
from tempfile import TemporaryDirectory
import math
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,inputs
from open_jump_v40 import OUT as TR,TAIL,Y,X,rows,save
from verify_returns_v40 import L
from event_history import ROOT,tape
CODE=Path(__file__).resolve()
OUT=X/('反转同一涨幅核对-'+sha(CODE)[:12])
NOTE='只比较冻结名单。相同信号与相同实际持有日期分别对齐。独立行情仅供同代码核查，成交报送不能证明开盘成交。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    def bind(p,h):
        check(sha(p)==h,p)
        pins[str(p)]=h
        return str(p)
    for folder,h in [(TAIL,'06fb85461b5ab511d393836ec9fcd97826bf708133af66e3cca191a7a6e36cc4'),(TR,'0f01c855afe21e1f57c8d9b1062324c67a6f2c0d87f8c0b6bfe1b8d244a1c126')]:
        meta=folder/'复验.json'
        bind(meta,h)
        for f,v in read(meta)['files'].items():bind(folder/f,v)
    db.read_parquet(bind(Y/'一日延迟逐股.parquet',read(TAIL/'复验.json')['pins'][str(Y/'一日延迟逐股.parquet')])).create_view('y')
    timing=L/'开盘与事件时钟.json'
    bind(timing,'b7f7bc7185f34013c94abaea19326a6f548cf3277c7a92bedf7bea304180e47e')
    files=[]
    for year in range(2015,2021):
        meta=L/str(year)/'核对.json'
        bind(meta,read(timing)['parts'][str(year)])
        files.append(bind(meta.parent/'日期证据.parquet',read(meta)['files']['日期证据.parquet']))
    db.read_parquet(files).create_view('refq')
    q=db.execute
    q("""create temp table cmp as select 'SHARADAR:'||sid sid,d,min(cmp) code,max(cmp) high_code
         from refq group by 1,2""")
    for t in (0,1):
        db.read_parquet(str(TR/f'大涨席位-{t}.parquet')).create_view(f'all{t}')
        q(f"""create temp table j{t} as select * from all{t} where scope='top20' and method='down_r'""")
    q("""create temp table joint as select coalesce(a.sid,b.sid) sid,coalesce(a.ticker,b.ticker) ticker,
        coalesce(a.buy_dt,b.buy_dt) en,coalesce(a.sell_dt,b.sell_dt) ex,
        case when a.sid is null then 'delay_only' when b.sid is null then 'original_only' else 'both' end bucket,
        a.d signal0,b.d signal1,coalesce(a.px,b.px) px,a.pos pos0,b.pos pos1,
        a.peak_adv adv0,b.peak_adv adv1,a.peak_day vol0,b.peak_day vol1,
        a.buy_min buy0,b.buy_min buy1,a.sell_min sell0,b.sell_min sell1
        from j0 a full join j1 b using(sid,buy_dt,sell_dt)""")
    check(q("""select count(*),count(distinct (sid,en,ex)),countif(bucket='both'),
            countif(bucket='both' and signal1>=signal0) from joint""").fetchone()==(107,107,63,0),'joint')
    check(q("""select count(*),countif(abs(a.px-b.px)>1e-9 or a.ticker<>b.ticker) from j0 a join j1 b
        using(sid,buy_dt,sell_dt)""").fetchone()==(63,0),'prices')
    q("""create temp table details as select j.*,p.code ref1,r.code ref2,
      u.open::double buy,v.open::double sell,u.volume::double vol_in,v.volume::double vol_out,
      u.closeunadj::double/u.close::double scale_in,v.closeunadj::double/v.close::double scale_out,
      o.down_r rank0,l.down_r rank1,o.ret old_move,l.new_price delayed_move
      from joint j left join cmp p on p.sid=j.sid and p.d=j.en left join cmp r on r.sid=j.sid and r.d=j.ex
      join stocks u on u.ticker=j.ticker and u.date::date=j.en join stocks v on v.ticker=j.ticker and v.date::date=j.ex
      left join y o on o.lane='short' and o.sid=j.sid and o.en=j.en and o.ex=j.ex and o.end2 is not null
      left join y l on l.lane='short' and l.sid=j.sid and l.start2=j.en and l.end2=j.ex""")
    check(q('select count(*),countif(abs(sell/buy-1-px)>1e-9 or px<.5) from details').fetchone()==(107,0),'align')
    cur=q('select * from details order by en,sid')
    keys=[k[0] for k in cur.description]
    data=[dict(zip(keys,r)) for r in cur.fetchall()]
    points={(r['ticker'],r[dt]) for r in data for dt in ('en','ex')}
    volumes={}
    for dt in sorted(set(d for _,d in points)):
        feed='FNSQ' if str(dt)<'2018-08-01' else 'CNMS'
        f=ROOT/(feed+'shvol'+dt.strftime('%Y%m%d')+'.txt')
        record=tape(str(dt),feed,[0])
        if not record:continue
        meta,v=record
        bind(f,meta['source']['sha256'])
        bind(f.with_suffix('.json'),meta['meta'])
        for sym,d in points:
            if d==dt and sym in v:volumes[sym,d]=(f.name,v[sym]['line'],float(v[sym]['raw'][4]))
    for r in data:
        for dt,suffix in [('en','in'),('ex','out')]:
            f,line,num=volumes.get((r['ticker'],r[dt]),(None,None,None))
            r['feed_'+suffix],r['line_'+suffix],r['reported_'+suffix]=f,line,num
        for t in '01':
            if r['signal'+t]:
                ratio=max(r['buy'+t]/r['buy']/r['vol_in'],r['sell'+t]/r['sell']/r['vol_out'])
                check(abs(ratio-r['vol'+t])<1e-8,'day shares')
        r['pp']=r['px']*5/1507
    save(td/'同一交易窗口.csv',data)
    by=[]
    for group in ('both','original_only','delay_only'):
        a=[r for r in data if r['bucket']==group]
        by.append(dict(group=group,windows=len(a),issuers=len({r['sid'] for r in a}),pp=math.fsum(r['pp'] for r in a),
          comparable_quotes=sum(all(r[k] in (1,2) for k in ('ref1','ref2')) for r in a),
          prints_both=sum(all((r[k] or 0)>0 for k in ('reported_in','reported_out')) for r in a),
          not_top_other=sum((r['rank1' if group=='original_only' else 'rank0'] or 0)>20 for r in a),
          missing_other=sum(r['rank1' if group=='original_only' else 'rank0'] is None for r in a),
          above_day=sum(max(r['vol0'] or 0,r['vol1'] or 0)>1 for r in a)))
    save(td/'时钟重叠.csv',by)
    risk=[r for r in data if max(r['vol0'] or 0,r['vol1'] or 0)>1]
    save(td/'超出全日成交量.csv',risk)
    signal=q("""select count(*),countif(y.new_price>=.5),countif(y.new_price is null),countif(y.new_price<.5)
        from y join j0 using(d,sid) where y.lane='short' and y.down_r<=20""").fetchone()
    check(signal==(88,4,2,82),'same signal')
    checks=[]
    for r in rows(TR/'成交压力与临界值.csv'):
        if r['method']!='down_r' or r['scope']!='top20' or r['baseline']!='both':continue
        t=r['shift']
        a=[z for z in data if z['signal'+t]]
        total=math.fsum(z['pp'] for z in a)
        exposed=math.fsum(z['pp'] for z in a if z['vol'+t]>1)
        check(abs(total-float(r['jump_pp']))<1e-9,'pp')
        for b in ('lo','hi'):
            net=float(r['other25_pp_'+b])
            checks.append(dict(delay=t,bound=b,net_pp=net,over_day_pp=exposed,remainder_pp=net-exposed,
                shortfall_20_pp=net-total/5,break_even_fraction=net/total if net>0 else None))
            check(abs(net-total/5-float(r['after_20pct_shortfall_'+b]))<1e-9,'sensitivity')
    save(td/'单侧贡献压力.csv',checks)
    print(by,checks)
    return pins,dict(signal=signal,unique=len(data),common=by[0]['windows'],flags=len(risk),points=len(points))
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

