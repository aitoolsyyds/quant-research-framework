"""Event overlay. Preserve underlying quotes; remove a known halted close from the price scenario."""
import math,csv
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha
from terminal_docs_v32 import RAW,verify_doc
from terminal_clauses_v32 import compact,clean
from event_history import tape,ROOT
from compare_delay_v40 import OUT as COMP,BASE,Y,X,bands,CODE as COMP_CODE
from drift_v40 import interval
CODE=Path(__file__).resolve()
OUT=X/('延迟事件复核-'+sha(CODE)[:12])
NOTE='仅覆盖此次查明的事件。保留原始价格与旧计算，LFIN 停牌价不再作为收盘情景成交，权重未分配给其他股票。未核金额不作零收益。'
NASDAQ='https://ir.nasdaq.com/news-releases/news-release-details/nasdaq-halts-longfin-corp'
DOCS=[('1699683/000149315218007500/form10-q.htm','e08a1a468d6d540cc5959d97e7f696a3256674c8ddd42a13c7340f84d4347e86',
        'on april 6, 2018, the nasdaq stock market llc','at least five (5) consecutive trading days'),
      ('949428/000110465918068495/a18-40235_18k.htm','e042b6eb0fafdb7987f5a82733f72c8d0e88e2e27f4dde3c83b7f4fdf19980e8',
        'november 14, 2018','on or about december 6, 2018'),
      ('949428/000110465918069784/a18-40464_125.htm','63764f30338ab733bd445fc770e76a88c731d7d77e182adcd6a69fc019a9f912',
        'cdti advanced materials','the nasdaq stock market')]
def evidence(td,pins):
    for rel,h,a,b in DOCS:
        p=RAW/rel
        check(h==verify_doc(rel)['sha256'],rel)
        pins[str(p)]=h
        text=compact(clean(p.read_text(errors='replace')))
        check(a in text and b in text and ('1699683/' not in rel or 'halted the trading' in text),rel)
    records=[]
    for day,symbol in [('2016-05-03','ONVI'),('2016-10-04','ONVI'),('2016-11-02','ONVI'),('2017-02-02','ONVI'),
        ('2016-11-02','MGCD'),('2015-02-18','HEIIQ'),('2018-04-09','LFIN')]+[('2018-12-'+x,'CDTI') for x in ['03','04','06','07']]:
        for feed in (['CNMS','FORF'] if symbol=='CDTI' else ['FNSQ']):
            f=ROOT/(feed+'shvol'+day.replace('-','')+'.txt')
            meta,data=tape(day,feed,[0])
            pins[str(f)]=meta['source']['sha256']
            pins[str(f.with_suffix('.json'))]=meta['meta']
            rec=data.get(symbol)
            records.append([day,symbol,feed,f.name,rec['line'] if rec else None,rec['raw'][4] if rec else None])
    with (td/'成交报送.csv').open('w') as f:
        w=csv.writer(f)
        w.writerow(['date','ticker','feed','file','line','volume_if_present'])
        w.writerows(records)
    write(td/'事件依据.json',dict(sec=[dict(url='https://www.sec.gov/Archives/edgar/data/'+r,sha256=h) for r,h,_,_ in DOCS],
      nasdaq=dict(url=NASDAQ,observation='公开页面人工核对，未自动下载。该网址直接归档请求 HTTP 403，另有本地 SEC 10-Q 和行情相互印证。',
         halt='2018-04-06T10:01:38-04:00',ticker='LFIN',last=28.189),
      interpretation='Form 25 与 8-K 仅说明申请与预计时间。CDTI 12月4日有同码场内证券报送，12月6日转为场外报送，不替代开盘证明。无正量报送不代表无交易。'))
def holdout(db,td):
    q=db.execute
    q("""create temp view exceptions as select * from y where lane='long' and cg<=(scored_n+4)//5 and
       ret is not null and new_price is null or lane='short' and down_r<=20 and ret>=.50 and new_price is null""")
    check(q("""select count(*),countif(ticker='ONVI'),countif(ticker='MGCD'),countif(ticker='CDTI'),
         countif(ticker='LFIN'),countif(ticker='HEIIQ'),countif(va=0 or vb=0) from exceptions""").fetchall()==[(11,7,1,1,1,1,10)],'scope')
    q("""copy (select lane,d,sid,ticker,en,ex,start2,end2,op1,op2,a,b,va,vb,ret,additional_action,outcome
        from exceptions order by lane,d,sid) to ? (format csv,header)""",[str(td/'延迟新增缺口专项.csv')])
    # Stop using the last pre-halt trade at either close boundary. Entries at the open are unchanged.
    q("""create temp table halted as select lane,d,sid,ticker,en,ex,up_r,down_r,scored_n,c1,c2,late,late_extra
      from y where ticker='LFIN' and date '2018-04-06' in (en,ex)""")
    check(q("""select count(*),count(late),countif(ex='2018-04-06' and c2=28.189 and down_r=1 and
        d='2018-04-03' and late_extra=0),countif(en='2018-04-06' and c1=28.189 and late is null)
        from halted""").fetchall()==[(2,1,1,1)],'price scope')
    q("""copy (select *,NULL::double validated_close_return,'HALT' reason from halted order by d)
       to ? (format csv,header)""",[str(td/'停牌覆盖.csv')])
    q("""create temp table adj as select *,case when ticker='LFIN' and date '2018-04-06' in (en,ex)
          then null else late end alt from y""")
    q("""create temp table close_replay as with ranked as (select lane,d,sid,ticker,scored_n n,alt,late_extra,ret,method,pos
         from adj unpivot(pos for method in(cm,cg,eq,up_r,down_r))),
       w0 as (select *,if(scope='top20',20,(n+4)//5) k,if(pos<=k,1./k,0.)-1./n wt
           from ranked cross join (values ('top20'),('fifth')) t(scope))
       select method,scope,d,countif(alt is null) missing,countif(alt is null and pos<=k) missing_top,
       fsum(wt*alt) px,fsum(wt*late_extra) cash,fsum(if(ret>=.50,alt*wt,0.)) orig_jump,
       fsum(if(alt is null,abs(wt),0.)) unresolved from w0 group by 1,2,3""")
    q("""create temp table revised as select a.method,a.scope,a.d,a.seq,a.total,a.orig,a.orig_px,a.late_buy,a.entry_px,
       a.late_both before_halt,c.px,c.cash,c.px+c.cash revised_gross,c.orig_jump,c.missing,c.missing_top,c.unresolved,
       a.sel_lo,a.sel_hi,a.base_lo,a.base_hi,a.wide_low,a.wide_high,a.orig_low,a.orig_high
       from prior a join close_replay c using(method,scope,d)""")
    check(q("""select count(*),countif(abs(before_halt-revised_gross)>1e-10),
       countif(abs(before_halt-revised_gross)>1e-10 and d<>'2018-04-03') from revised""").fetchall()==[(6452,4,0)],'isolate')
    quotes=q("""select sid,d,up_r,down_r,scored_n,1+alt+late_extra gross from adj
       where lane='short' and d in (date '2018-04-03',date '2018-04-04')""").fetchall()
    for idx,method in enumerate(('up_r','down_r'),2):
        for scope in ['top20','fifth']:
            def compute(pool):
                chosen=[{} for _ in range(2)]
                for r in quotes:
                    key=r[1].day-3
                    if pool or r[idx]<=(20 if scope=='top20' else math.ceil(r[4]/5)):
                        chosen[key][r[0]]=r[5]
                vals=bands(*chosen,0)
                for i,cap in enumerate((2,None)):
                    lo,hi,_=interval(chosen[0],chosen[1].keys(),cap)
                    check(abs(lo-vals[2*i])<1e-10 and abs(hi-vals[2*i+1])<1e-10,'overlay')
                return vals
            s,b=compute(False),compute(True)
            q("""update revised set sel_lo=?,sel_hi=?,base_lo=?,base_hi=?,wide_low=?,wide_high=?
                where method=? and scope=? and d='2018-04-04'""",[s[0],s[1],b[0],b[1],s[2]-b[3],s[3]-b[2],method,scope])
    q("""create temp table summary0 as select method,scope,segment,bps,count(*) periods,
           avg(orig)*100 orig_pp,avg(late_buy)*100 buy_pp,avg(before_halt)*100 stale_pp,
           avg(revised_gross)*100 revised_pp,avg(revised_gross-before_halt)*100 change_pp,
           avg(orig-bps/10000.*orig_high)*100 orig_lo,avg(orig-bps/10000.*orig_low)*100 orig_hi,
           avg(revised_gross-bps/10000.*(sel_hi-base_lo))*100 close_lo,
           avg(revised_gross-bps/10000.*(sel_lo-base_hi))*100 close_hi,
           avg(revised_gross-bps/10000.*sel_hi)*100 free_lo,avg(revised_gross-bps/10000.*sel_lo)*100 free_hi,
           avg(revised_gross-bps/10000.*wide_high)*100 wide_lo,avg(revised_gross-bps/10000.*wide_low)*100 wide_hi,
           sum(missing_top) missing_top,sum(missing) missing_pool,countif(missing=0) full_dates,
           avg(orig_jump)*100 jump_close_pp,avg(unresolved)*100 abs_missing_pct
           from revised cross join (values (0),(5),(10),(25),(50)) b(bps)
           cross join lateral (values ('all'),(if(seq*2<=total,'first','last')),(year(d)::varchar)) a(segment)
           group by 1,2,3,4""")
    check(q("""select count(*),countif(close_lo>close_hi+1e-9 or wide_lo>close_lo+1e-9 or wide_hi<close_hi-1e-9)
       from summary0""").fetchall()==[(450,0)],'fees')
    for t,name in [('summary0','收盘核查后汇总'),('revised','收盘核查后逐期')]:
        q('copy (select * from '+t+' order by all) to ? (format csv,header)',[str(td/(name+'.csv'))])
def run(db,td):
    pins={}
    for folder,h in [(BASE,'c1e6a3de61ddcfd06ab495b7b4e707c1df5e2920e6aa9be79cb0bf57234eb801'),
        (Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784'),
        (COMP,'5f8f9d702d119e6b9c67049f0ac19d2d2401af11b2cd88a89eee116a443cfd17')]:
        p=folder/'复验.json'
        check(sha(p)==h and all(sha(folder/k)==v for k,v in read(p)['files'].items()),'source')
        pins[str(p)]=h
    check(sha(COMP_CODE)==read(COMP/'复验.json')['files'][COMP_CODE.name],'drift')
    db.read_csv(str(BASE/'逐期时点.csv')).create_view('prior')
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('y')
    evidence(td,pins)
    holdout(db,td)
    return pins,dict(trading_halts_applied=1,close_periods=6452,compared=6448,unresolved_cases=11)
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

