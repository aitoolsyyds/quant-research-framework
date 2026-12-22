"""Ex post full-session volume diagnostics only. Never a filter for signals or outcomes."""
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha,inputs
from tail_capacity_v40 import OUT as J,C,A,X
CODE=Path(__file__).resolve()
OUT=X/('换仓日成交复核-'+sha(CODE)[:12])
NOTE='冻结排名不变。按开盘计的换仓名义金额除以开盘价与当日成交量的乘积。仅度量事后需求，非开盘流动性或成交证明。按固定名义规模分别诊断每次换仓。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    for folder,h,f,v in [(A,'ce978c36ab69d9f802e3867cd4c4d15987038548a25d240f58387318e3dac433','逐股换仓区间.parquet','legs'),
       (J,'91b77c829b3f3aae94ba6290675af1a8a8bdd75e2fcfc12565d7875696b6c5e8','毛利组大涨席位.csv','picks'),
       (C,'8d48cf092de60d00edaf0a168fbb4323df16b17950d77e9f848d026e2a06b6c1','逐期压力.csv','prior')]:
        meta=folder/'复验.json'
        check(sha(meta)==h,meta)
        pins[str(meta)]=h
        p=folder/f
        pins[str(p)]=read(meta)['files'][f]
        check(sha(p)==pins[str(p)],p)
        (db.read_csv if f.endswith('.csv') else db.read_parquet)(str(p)).create_view(v)
    q=db.execute
    q("""create temp table daylegs as select l.*,s.open::double op,s.volume::double vol,
      case when s.open::double>0 and s.volume::double>0 then s.open::double*s.volume::double end day_usd
      from legs l left join stocks s on s.ticker=l.ticker and s.date::date=l.trade_dt""")
    check(q("""select count(*),countif(year(trade_dt)>2020 or trade_dt<=lock_dt) from daylegs""").fetchall()==[(3924953,0)],'day legs')
    q("""create temp table alert as select aum,lane,method,scope,obs,
       countif(tmin*aum>day_usd*.01) above1,countif(tmin*aum>day_usd*.1) above10,
       countif(tmin*aum>day_usd) above100,countif(tmax>0 and day_usd is null) gap,
       countif(tmin*aum>day_usd*.1 and tmax*aum<=adv*.01) quiet_then_large,
       fsum(if(tmin*aum>day_usd*.1,tmin,0)) min10,
       fsum(if(tmin*aum>day_usd*.1,tmax,0)) flagged10_hi,
       fsum(if(tmax*aum>day_usd*.1 or day_usd is null,tmax,0)) possible10,
       fsum(if(tmax*aum<=day_usd*.1,tmin,0)) other10
       from daylegs cross join (values (10000),(100000),(1000000)) sizes(aum)
       group by all""")
    q("""create temp table paired as select x.*,p.above10 base_above10,p.gap base_gap,
      s.net_lo,s.net_hi,s.top_hi,s.base_hi,least(x.possible10,greatest(0,s.top_hi-x.other10)) max10,
      least(p.possible10,greatest(0,s.base_hi-p.other10)) base_max10,p.min10 base_min10
      from alert x join alert p on x.lane=p.lane and x.obs=p.obs and x.aum=p.aum and p.method='pool'
      join prior s on x.aum=s.aum and x.method=s.method and x.scope=s.scope and x.obs=s.obs""")
    check(q("""select count(*),countif(min10>max10+1e-9 or base_min10>base_max10+1e-9 or
      above100>above10 or above10>above1) from paired""").fetchall()==[(19356,0)],'bands')
    q("""create temp table cap as select method,scope,aum,count(*) periods,sum(above1) legs1,sum(above10) legs10,
      sum(above100) legs100,sum(gap) unknown_n,sum(quiet_then_large) quiet_then_large,
      countif(above10>0) affected_dates,countif(above100>0) exceeded_dates,
      countif(gap>0) unknown_dates,100*avg(min10) min10_pct,100*avg(max10) max10_pct,
      100*avg(net_lo-.005*(max10-base_min10)) extra_lo_pp,100*avg(net_hi-.005*(min10-base_max10)) extra_hi_pp
      from paired group by all""")
    q("""create temp table leaders as select j.*,a.vol vol_in,b.vol vol_out,
        a.target start_target,a.day_usd entry_usd,b.day_usd exit_usd,
        100000*a.tmin/a.day_usd part_in_lo,100000*a.tmax/a.day_usd part_in_hi,
        100000*b.tmin/b.day_usd part_out_lo,100000*b.tmax/b.day_usd part_out_hi
      from picks j join daylegs a on j.sid=a.sid and j.en=a.trade_dt and a.method='cg' and a.scope='fifth'
      join daylegs b on j.sid=b.sid and j.ex=b.trade_dt and b.method='cg' and b.scope='fifth'
      where j.op1=a.op and j.op2=b.op and a.target>0""")
    check(q("""select count(*),countif(entry_usd is null or exit_usd is null
      or abs(buy_lo*100000/op1/vol_in-part_in_lo)>1e-9
      or abs(next_lo*100000/op2/vol_out-part_out_lo)>1e-9) from leaders""").fetchall()==[(57,0)],'units')
    q("""create temp table flagged as select lane,method,scope,obs,trade_dt,ticker,sid,tmin,tmax,op,vol,adv,day_usd,unresolved,
      case when day_usd is null then 'missing' when tmin*100000>day_usd then 'above100'
        when tmin*100000>day_usd*.10 then 'above10' else 'possible' end reason
      from daylegs where method<>'pool' and tmax>0 and (day_usd is null or tmax*100000>day_usd*.1)""")
    check(q("""select sum(legs10),sum(legs100),sum(unknown_n) from cap where aum=100000""").fetchall()==q(
      """select countif(reason in ('above10','above100')),countif(reason='above100'),countif(reason='missing') from flagged""").fetchall(),'detail sums')
    for t,f in [('cap','全日成交压力'),('paired','逐期交易量'),('leaders','大涨两端核查'),('flagged','十万美元重点换仓')]:
        q('copy (select * from '+t+' order by all) to ? (format csv,header)',[str(td/(f+'.csv'))])
    return pins,dict(keys=3924953,stats=q("""select ticker,vol_in,vol_out,round(part_in_lo*100,3),round(part_out_lo*100,3)
       from leaders where greatest(part_in_lo,part_out_lo)>.10 order by 1""").fetchall())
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

