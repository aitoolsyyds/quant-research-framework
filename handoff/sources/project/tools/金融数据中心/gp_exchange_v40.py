"""Check historical acquisition rights, original share units and the timing of failed entries."""
from pathlib import Path
from tempfile import TemporaryDirectory
from decimal import Decimal as Dec
from datetime import date
import csv,math
from returns_v40 import M,O,V,check,guard,external_output_lock,connect,read,write,now,sha,inputs
from gp_event_bounds_v40 import OUT as G,X
from terminal_clauses_v32 import compact,clean,RAW
from terminal_docs_v32 import verify_doc
CODE=Path(__file__).resolve()
OUT=X/('盈利组换股与入场-'+sha(CODE)[:12])
NOTE='按历史原股单位核对现金与换股请求权。未核实交割、到账、可卖性、税费和零碎股，仅做事后估值情景。原持有与新入场分开。'
TABLE="""AMCC|711065/000119312517019941/d327465d8k.htm|79b3801c49cbd20894c2f7352c6e8dea1737c96f79e003ae83f984df5e140aaf|2017-01-26|3.25|0.1089|MTSI|macom completed its acquisition
CHUBA|1665658/000110465918034678/a18-13930_38k.htm|0cac1edbc826c3c561c43aaceeaae477dee94ac6a0bd1c87967923344954f068|2018-05-21|22.75|0||right to receive $22.75
CTRL|1259515/000110465919043233/a19-9524_78k.htm|11285eaf9f0ae892a97439ace717af48ad2b796ff2b8d5967f650f8d766191f9|2019-08-01|23.91|0||open of trading on august 1, 2019
ELNK|1102541/000110465917012010/a17-7223_18k.htm|1ed11b59740b7e81ff8764a795336d8f1da45409986a9e872b356f7020ef39f6|2017-02-27|0|0.818|WINMQ|of windstream common stock
GLDC|42228/000114420416126452/v449738_8k.htm|b6e69c39812189ea55aa8efd9b3570603faa549c52e19a5e838f20039a88d00b|2016-09-30|12.00|0||right to receive $12.00
HDP|1610532/000162828019000078/hdp8-k.htm|e9eca201a331cd521b2a9fc0519dc0f4b0b6b3ff98b586e01a113bfb4c0c2391|2019-01-03|0|1.305|CLDR|was halted before the opening of trading
HSNI|1355096/000155837018001400/lint-20171231x10k.htm|5ab502eb4c38e4473350089ceacd82fa5f36f2344d9951c3a0c7b4f9cdda99aa|2017-12-29|0|1.65|QVCAQ|1.65 shares of series a qvc group common stock
NTRI|1096376/000119312519069309/d718101d8k.htm|1397b6e2c23a1882f5c486108999606260a416a91d38e559533cffa26d8e19e0|2019-03-08|38.75|0.2141|TVTY|of tivity health
SKUL|1423542/000119312516729211/d452103d8k.htm|ebecb37e09f660da0f4c0d998636fc53532af0c6912ff015f056b979739f3b1e|2016-10-03|6.35|0||amount in cash equal to the offer price
ZU|1478484/000119312515335489/d78857d8k.htm|133abd16f0fd346d185a6ef0a477c313d5cafdd41533f765fde102ad7db5c14c|2015-10-01|9.375|0.3098|QVCAQ|0.3098 of a share"""
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    def bind(p,h):
        check(sha(p)==h,p)
        pins[str(p)]=h
        return str(p)
    bind(G/'复验.json','3488cf66252c7759cc74d366c470b6ece922917fefda279104f063d6cdc2dbf5')
    db.read_csv(bind(G/'逐股情景.csv',read(G/'复验.json')['files']['逐股情景.csv'])).create_view('raw0')
    d=O/'02_标准化数据/descriptions'/V
    bind(d/'manifest.json','f0f575bfe36eae62e11721e28d998bec79953cc637136e0afe67d000020999e6')
    db.read_parquet(bind(d/'data.parquet',read(d/'manifest.json')['files'][str(d/'data.parquet')])).create_view('dictionary0')
    q=db.execute
    check(q("""select count(*) from dictionary0 where "table"='stocks' and
       ((indicator in ('open','close') and description like '%; adjusted for stock splits%')
       or (indicator='closeunadj' and description like '%not adjusted for stock splits%'))""").fetchone()==(3,),'price basis')
    q("create temp table doc(ticker varchar,filing varchar,sec_day date,cash double,ratio double,recipient varchar,digest varchar)")
    for line in TABLE.splitlines():
        symbol,rel,digest,day,cash,ratio,new,anchor=line.split('|')
        p=RAW/rel
        h=verify_doc(rel)
        bind(p,digest)
        bind(p.with_suffix(p.suffix+'.json'),h['receipt'])
        text=compact(clean(p.read_text(errors='replace')))
        check(anchor in text and date.fromisoformat(day).strftime('%B %d, %Y').lower().replace(' 0',' ') in text
          and (not Dec(cash) or '$'+cash in text) and (not Dec(ratio) or ratio in text),symbol)
        q("insert into doc values (?,?,?,?,?,?,?)",[symbol,rel,day,cash,ratio,new,digest])
    q("""create temp table z as select * from raw0 where bucket='UNPRICED'""")
    q("""create temp table acquisition as select z.sid,z.d,max(date::date) provider_day,
        max(try_cast(value as double)) filter(where action='acquisitionstock') shares,
        max(try_cast(value as double)) filter(where action='acquisitioncash') usd,
        max(contraticker) filter(where action='acquisitionstock') acquirer
        from z join actions a using(ticker) where a.date::date between z.d and z.end2
        and action in ('acquisitioncash','acquisitionstock') group by 1,2""")
    q("""create temp table bars as select ticker,date::date dt,open::double op,close::double cl,closeunadj::double raw_cl,
          volume::double vol,open::double between low::double and high::double and low::double>0 and
          close::double>0 and closeunadj::double>0 and volume::double>0 ok
        from stocks where date::date in (select start2 from z union select end2 from z)""")
    q("""create temp table evidence as select z.d,z.sid,z.ticker,z.picked,z.start2,z.end2,z.n,z.k,z.wt,z.outcome,
       z.a,z.va,z.vb,z.actual,ac.provider_day,ac.shares,ac.usd,ac.acquirer,dc.* exclude(ticker),
       m.permaticker successor_id,m.name successor,m.relatedtickers aliases,
       a.ok entry_supported,a.op entry_op,a.cl entry_cl,a.raw_cl entry_raw,b.op successor_op,b.cl successor_cl,
       b.raw_cl successor_unadjusted_close,b.ok successor_supported,
       case when b.ok then b.op*b.raw_cl/b.cl end successor_open_unadjusted,
       (select string_agg(action,',' order by action) from actions where ticker=dc.recipient
            and date::date>dc.sec_day and date::date<=z.end2) later_actions
       from z left join acquisition ac using(d,sid)
       left join doc dc using(ticker) left join bars a on a.ticker=z.ticker and a.dt=z.start2
       left join bars b on b.ticker=dc.recipient and b.dt=z.end2
       left join tickers m on m.ticker=dc.recipient and m."table"='stocks'""")
    check(q("""select count(*),count(distinct (d,sid)),countif(picked),countif(filing is not null),
          countif(filing is not null and (not picked or provider_day is null or coalesce(usd,0)<>cash
          or coalesce(shares,0)<>ratio or coalesce(acquirer,'')<>recipient)) from evidence""").fetchone()==(132,132,28,14,0),'align')
    q("""create temp table audit as with x as (select *,
        case when filing is not null and sec_day<=start2 and entry_op is null then 'NO_NEW_ENTRY'
             when filing is not null and sec_day>start2 and sec_day<=end2 and entry_supported and entry_op=a
              and entry_raw=entry_cl and (ratio=0 or (successor_supported and successor_id is not null and later_actions is null))
                then if(ratio=0,'CASH_RIGHT','SHARE_RIGHT')
             when va=0 or vb=0 then 'ZERO_VOLUME'
             when entry_op is null then 'ENTRY_ABSENT'
             when actual like '%acquisitionstock%' then 'OTHER_STOCK'
             when actual like '%delist%' then 'VENUE_OR_TERMINATION'
             else 'OTHER_ACTION' end reason from evidence),
        y as (select *,case when reason in ('CASH_RIGHT','SHARE_RIGHT') then
          (cash+coalesce(ratio*successor_open_unadjusted,0))/entry_op-1 end right_price,
          case when reason='SHARE_RIGHT' then (cash+ratio*successor_op)/entry_op-1 end invalid_mixed_units
        from x)
        select *,right_price*wt*100/70 delta_pp from y""")
    records=q("""select reason,count(*),countif(picked),sum(delta_pp) from audit group by 1 order by 1""").fetchall()
    print(records,flush=True)
    q("""copy (select * from audit order by picked desc,reason,d,sid) to ? (format csv,header)""",[str(td/'剩余132项.csv')])
    q("""copy (select * from audit where picked order by reason,d,sid) to ? (format csv,header)""",[str(td/'入选28项.csv')])
    rows=list(csv.DictReader((td/'入选28项.csv').open()))
    total=Dec(0)
    for r in rows:
        if not r['right_price']:
            check(not r['delta_pp'],'missing leg')
            continue
        stock=Dec(0)
        if Dec(r['ratio']):
            stock=Dec(r['ratio'])*Dec(r['successor_op'])/(Dec(r['successor_cl'])/Dec(r['successor_unadjusted_close']))
        v=(stock+Dec(r['cash'])-Dec(r['a']))/Dec(r['a'])
        check(abs(v-Dec(r['right_price']))<Dec('1e-9'),'units')
        total+=v*(1/Dec(r['k'])-1/Dec(r['n']))*100/70
    check(abs(float(total)-sum(float(r['delta_pp']) for r in rows if r['delta_pp']))<1e-10,'total')
    return pins,dict(counts=records,price_effect_pp=float(total),basis='cash and marked stock only, no dividends, no fill assumed')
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

