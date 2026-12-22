"""One-session price sensitivity check on the frozen short panel. Do not infer identity from symbols."""
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,inputs
from gp_months_v40 import X,Y,bind
from kibot_reference import inventory,BRANCH,LEDGER
CODE=Path(__file__).resolve()
OUT=X/('短线双时点同码比对-'+sha(CODE)[:12])
NOTE='原开盘与晚一日共用1507日。异源按同码同日比对，保留拆并股与价格口径疑点，不改原行情及名单。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    bind(pins,Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784','一日延迟逐股.parquet')
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('yp')
    q=db.execute
    q("""create temp table ys as select d,sid,ticker,en,ex,start2,end2,up_r,down_r,scored_n n,
        op1,op2,ret,extra,a,b,new_price,new_extra from yp where lane='short' and end2 is not null""")
    check(q("""select count(*),count(distinct d),countif((year(d)>=2015 and d<en and en<ex and ex=start2
        and start2<end2 and year(end2)<=2020) is not true) from ys""").fetchone()==(2460539,1507,0),'dates')
    check(q("""select count(*) from ys y anti join pool p on p.lane='short' and (p.d,p.sid,p.ticker,p.up_r,p.down_r,p.en,p.ex)
       =(y.d,y.sid,y.ticker,y.up_r,y.down_r,y.en,y.ex)""").fetchone()==(0,),'frozen')
    dates=q("select distinct unnest([en,ex,end2]) from ys").fetchall()
    wanted={d.strftime('%m/%d/%Y').encode():d.isoformat().encode() for d, in dates}
    syms=[s for s, in q("select distinct ticker from ys order by ticker").fetchall()]
    reg=inventory()['split']
    pins[str(LEDGER)]=sha(LEDGER)
    src=td/'input.csv'
    with src.open('wb') as out:
        for sym in syms:
            if sym not in reg:continue
            p=BRANCH/'raw/kibot/split'/(sym+'.csv')
            check(',' not in sym and p.resolve().is_relative_to(M.parents[1].resolve()) and sha(p)==reg[sym]['sha256'],'quote source')
            pins[str(p.resolve())]=reg[sym]['sha256']
            with p.open('rb') as f:
                for i,line in enumerate(f,1):
                    token,_,rest=line.partition(b',')
                    if token in wanted:
                        out.write(b','.join((sym.encode(),wanted[token],str(i).encode(),rest.strip()))+b'\n')
    q("""create temp table bars as select ticker,dt,lin,op,vol,
         (isfinite(op) and isfinite(hi) and isfinite(vol) and vol>0 and lo>0 and lo<=op and op<=hi and lo<=cl and cl<=hi) valid
         from read_csv(?,header=false,columns={'ticker':'VARCHAR','dt':'DATE','lin':'INTEGER','op':'DOUBLE',
         'hi':'DOUBLE','lo':'DOUBLE','cl':'DOUBLE','vol':'DOUBLE'})""",[str(src)])
    src.unlink()
    check(not q("select ticker,dt from bars group by all having count(*)>1").fetchall(),'duplicate')
    q("""create temp table splits as select ticker,date::date dt,value::double factor from actions where action='split'""")
    print('bars',q('select count(*),count(distinct ticker) from bars').fetchall(),flush=True)
    path=td/'短线同码两端.parquet'
    q("""copy (with p as (
         select d,sid,ticker,n,up_r,down_r,0 t,en dt1,ex dt2,op1 x,op2 y,ret r,extra cash from ys union all
         select d,sid,ticker,n,up_r,down_r,1 t,start2,end2,a,b,new_price,new_extra from ys),
         z as (select p.*,s.factor,l.lin l1,h.lin l2,l.op k1,h.op k2,
             case when r is null then 'primary_gap' when l.lin is null or h.lin is null then 'missing'
             when (l.valid and h.valid) is not true then 'bar' when s.ticker is not null then 'split' else 'match' end flag
             from p left join bars l on p.ticker=l.ticker and l.dt=p.dt1
             left join bars h on p.ticker=h.ticker and h.dt=p.dt2
             left join splits s on p.ticker=s.ticker and p.dt2=s.dt)
         select *,case when flag='match' then k2/k1-1-r end delta from z order by t,d,sid)
        to ? (format parquet,compression zstd)""",[str(path)])
    db.read_parquet(str(path)).create_view('paired')
    check(q("""select count(*),countif(r is not null and (abs(r-(y/x-1))<1e-10 and x>0 and y>0) is not true),
       countif(delta is not null and not isfinite(delta)) from paired""").fetchone()==(4921078,0,0),'returns')
    check(not q("""select d,t from paired group by d,t having count(*)<>max(n) or count(distinct sid)<>min(n)
        or count(distinct up_r)<>min(n) or count(distinct down_r)<>min(n) or least(min(up_r),min(down_r))<>1
        or greatest(max(up_r),max(down_r))<>count(*)""").fetchall(),'ranking')
    q("""copy (select * from paired where flag='split' or abs(delta)>.05 order by abs(delta) desc,t,d,sid)
         to ? (header,format csv)""",[str(td/'拆并股及大差异.csv')])
    stats=q('select t,flag,count(*),countif(up_r<=20),countif(down_r<=20),max(abs(delta)) from paired group by all order by t,flag').fetchall()
    return pins,dict(counts=stats,symbols=len(syms),dates=len(wanted),matched=1507)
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

