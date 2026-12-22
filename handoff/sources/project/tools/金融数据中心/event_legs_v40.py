"""Frozen C diagnostics. Only SIC reclassifications affect price coverage. Deal terms never count as fills."""
import csv
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import terminal_clauses_v32 as sec
from returns_v40 import M, METHODS, inputs, guard, external_output_lock, check, now, read, write, sha, connect
from verify_returns_v40 import X
from pressure_v40 import A

CODE=Path(__file__).resolve()
DEST=X/('缺口与日内拆解-'+sha(CODE)[:12])
SIC='sicchangefrom,sicchangeto'
CASH='acquisitionby,acquisitioncash,delisted,other:acquisitionof'

def load(db):
    pins=inputs(db)
    db.fetchall()
    def pin(path,h):
        check(sha(path)==h,path)
        pins[str(path)]=h
    for receipt,digest,files in [
        (X/'运行回执.json','29cf0a5622d2e8a062cb635c65389a80d3b51a2c647319e54b97879e607db1dc',
         {'同池逐股':'panel','逐期对照':'period0'}),
        (A/'核对.json','16a5c2e24a841522a75e1fb30b3014ef354d4c9ec81028c4283dcdc148a884fc',{'全部席位':'seats'}),
        (sec.REPORT,'cc7e2ced78ede653212fc8820730062606dce3bf4ccea52895e1b030f3f98227',{'原件条款定位':'clauses'}),
        (sec.INDEX,'c931d7ea024e6db8b7336aa8d768935beec535066c76640d96981d1cdc12bfe9',{'证券末日':'lasts'}),
        (sec.INPUT,'9bf44ea3f4605b922a24da2ad77e7c5791ef1f08a21382004e9155363af8b488',{})]:
        pin(receipt,digest)
        for name,view in files.items():
            p=receipt.parent/(name+('.csv' if view=='period0' else '.parquet'))
            pin(p,read(receipt)['files'][p.name])
            (db.read_csv if p.suffix=='.csv' else db.read_parquet)(str(p)).create_view(view)
    q=db.execute
    check(q("""select count(*),count(distinct (lane,d,sid)),countif(en<=d or ex<=en or year(ex)>2020)
        from panel join pool using(lane,d,sid,ticker,en,ex)""").fetchall()==[(2490063,2490063,0)],'scope')
    return pins

def details(db,td,pins):
    q=db.execute
    q("""create temp table recodes as
      with a as (select ticker,date::date dt,action from actions
        union all select contraticker,date::date,'other:'||action from actions
        where contraticker<>ticker and contraticker<>'')
      select p.lane,p.d,p.sid,p.ticker,p.en,p.ex,p.op1,p.op2,p.vol1,p.vol2,min(dt) event_day,
        p.op2/p.op1-1 as recode_r from panel p join a using(ticker)
      where p.status='EVENT' and p.events=? and p.identity_ok and p.state1='OK' and p.state2='OK'
        and p.d<dt and dt<=p.ex
      group by all having count(*)=2 and min(dt)=max(dt) and countif(action='sicchangefrom')=1
        and countif(action='sicchangeto')=1""",[SIC])
    q("""create temp table candidates as
      select p.lane,p.d,p.sid,p.ticker,p.en,p.ex,p.op1,p.cm,p.cg,p.eq,c.acc,c.rel,c.event_day,
        c.vendor_value,c.first_pos,c.second_pos,l.cik,l.last_d,l.other_venue_or_code,l.distress,
        s.close::double ca,s.closeunadj::double ua,s.open::double op,
        (select count(*) from actions a where a.ticker=p.ticker and a.action='acquisitioncash'
         and a.date::date=c.event_day and a.value::decimal(30,10)=c.vendor_value::decimal(30,10)) matching
      from panel p join clauses c on p.sid='SHARADAR:'||c.sid and c.event_day>p.en and c.event_day<=p.ex
      join lasts l on l.sid=c.sid and l.ticker=p.ticker
      join stocks s on s.ticker=p.ticker and s.date::date=p.en
      where p.lane='long' and p.status='EXIT_ABSENT' and p.events=? and p.state1='OK' and p.identity_ok
        and c.leg='acquisitioncash' and c.flags='' and c.evidence='TOKEN_BOTH'""",[CASH])
    q("create temp table evidence(rel varchar,term_check varchar,digest varchar,amount_context varchar)")
    meta=read(sec.INPUT)['files']
    rows=q('select rel,cik,acc,event_day,first_pos,second_pos,vendor_value from candidates order by rel').fetchall()
    check(len(rows)==len(set(r[0] for r in rows))==34,'cash candidates')
    for rel,cik,acc,day,i,j,amount in rows:
        path=sec.RAW/rel
        check(rel.startswith(str(int(cik))+'/'+acc.replace('-','')+'/'),'identity')
        digest=sha(path)
        check(digest==meta[rel]['sha256'],'filing')
        pins[str(path)]=digest
        raw=path.read_text(errors='replace')
        alternate=sec.Text()
        alternate.feed(raw)
        alternate.close()
        t=sec.compact(sec.clean(raw))
        other=sec.compact(' '.join(alternate.items))
        for text,pos in [(t,i),(other,j)]:
            hit=sec.CASH.match(text,pos)
            check(hit and Decimal(hit[1].replace(',',''))==Decimal(amount),'USD amount')
        state='SAME_DATE_MENTION'
        if day.strftime('%B %d, %Y').lower().replace(' 0',' ') not in t:
            state='DATE_PENDING'
        if 'right to receive' not in t or 'cash' not in t or 'merger' not in t:
            state='TERMS_PENDING'
        q('insert into evidence values (?,?,?,?)',[rel,state,digest,t[i-130:i+105]])
    q("""create temp table deals as select *,case when term_check='SAME_DATE_MENTION'
        and ca=ua and ca>0 and op=op1 and event_day=last_d and event_day<ex and matching=1
        and not other_venue_or_code and not distress
        then vendor_value::double/op1-1 end cash_scenario_r from candidates join evidence using(rel)""")
    for table,name in [('recodes','行业代码复核'),('deals','收购条款情景')]:
        q(f'copy (select * from {table} order by d,sid) to ? (format csv,header)',[str(td/(name+'.csv'))])
def compare(db,td):
    q=db.execute
    q("""create temp table parts as
       select p.lane,p.d,p.sid,p.ticker,p.cm,p.cg,p.eq,p.up_r,p.down_r,p.price_r,
       r.recode_r,c.cash_scenario_r,p.op1,p.op2,
       case when p.lane='short' and p.price_r is not null and s.close::double between s.low::double and s.high::double
         and s.open::double=p.op1 then s.close::double end close1
       from panel p left join recodes r using(lane,d,sid,ticker)
       left join deals c using(lane,d,sid,ticker)
       left join stocks s on p.ticker=s.ticker and p.en=s.date::date and p.lane='short'""")
    check(q("select count(*),countif(lane='short' and price_r is not null and close1 is null) from parts").fetchall()==[(2490063,0)],'entry close coverage')
    q("""create temp view legs as select *, (close1-op1)/op1 as intraday,(op2-close1)/op1 as gap from parts""")
    # Calculate the pool once per date. Every recorded contribution uses the original denominator.
    q("""create temp table changes as with b as (
       select lane,d,count(*) base_n,count(recode_r) base_sic,count(cash_scenario_r) base_deal,
       sum(recode_r)/count(*) base_sic_c,sum(cash_scenario_r)/count(*) base_deal_c,
       sum(intraday)/count(*) base_day,sum(gap)/count(*) base_gap from legs group by lane,d),
       t as (select lane,d,method,count(*) seats_n,count(recode_r) seat_sic,count(cash_scenario_r) seat_deal,
          sum(recode_r)/20 seat_sic_c,sum(cash_scenario_r)/20 seat_deal_c,
          sum(intraday)/20 seat_day,sum(gap)/20 seat_gap
          from legs unpivot (pos for method in (cm,cg,eq,up_r,down_r)) where pos<=20 group by lane,d,method)
       select lane,d,method,scored_n,priced,covered,contribution_diff,base_n,seats_n,seat_sic,base_sic,
         seat_deal,base_deal,seat_sic_c,base_sic_c,seat_deal_c,base_deal_c,
         coalesce(seat_sic_c,0)-coalesce(base_sic_c,0) sic_delta,
         coalesce(seat_deal_c,0)-coalesce(base_deal_c,0) scenario_delta,
         seat_day,base_day,seat_gap,base_gap,seat_day-base_day day_diff,seat_gap-base_gap gap_diff
       from period0 join t using(lane,d,method) join b using(lane,d)""")
    check(q("""select count(*),count(distinct (method,d)),countif(base_n<>scored_n or seats_n<>20
       or priced+seat_sic+seat_deal>20 or covered+base_sic+base_deal>base_n
       or (lane='short' and (day_diff is null or gap_diff is null or abs(day_diff+gap_diff-contribution_diff)>1e-11)))
       from changes""").fetchall()==[(3226,3226,0)],'period counts and decomposition')
    q("""copy (select * from changes order by method,d) to ? (format csv,header)""",[str(td/'逐期核对.csv')])
    q("""copy (select s.d,s.sid,s.ticker,s.en,s.ex,s.cmp1,s.cmp2,s.adv20,s.ua,
        l.op1,l.close1,l.op2,l.intraday,l.gap,l.price_r from seats s join legs l using(lane,d,sid,ticker)
        where s.jump and s.method='down_r' and l.close1=s.ca order by s.d,s.sid) to ? (format csv,header)""",
        [str(td/'反转大涨拆解.csv')])
    q("""copy (select method,count(*) periods,sum(20-priced) old_missing,sum(seat_sic) newly_priced,
       sum(20-priced-seat_sic) still_missing,sum(seat_deal) deal_scenarios,
       countif(covered+base_sic=base_n and priced+seat_sic=20) complete_periods,
       100*avg(contribution_diff) original_pp,100*avg(sic_delta) sic_pp,
       100*avg(contribution_diff+sic_delta) revised_price_pp,100*avg(scenario_delta) deal_increment_pp,
       100*avg(day_diff) original_day_pp,100*avg(gap_diff) original_gap_pp
       from changes group by method order by method) to ? (format csv,header)""",[str(td/'五榜影响.csv')])

def verify(td):
    def rows(name):
        with (td/(name+'.csv')).open() as f:return list(csv.DictReader(f))
    periods=rows('逐期核对')
    jumps=rows('反转大涨拆解')
    pool={}
    for field,filename in [('sic','行业代码复核'),('deal','收购条款情景')]:
        for r in rows(filename):
            value=r['recode_r' if field=='sic' else 'cash_scenario_r']
            if not value:continue
            ret=Decimal(r['op2' if field=='sic' else 'vendor_value'])/Decimal(r['op1'])-1
            check(abs(ret-Decimal(value))<Decimal('1e-12'),'amount')
            group=pool.setdefault((field,r['lane'],r['d']),{})
            check(r['sid'] not in group,'duplicate event')
            group[r['sid']]=ret
    seats={}
    with (A/'缺口419.csv').open() as f:
        for r in csv.DictReader(f):
            seats.setdefault((r['method'],r['d']),set()).add(r['sid'])
    for r in periods:
        for field in ['sic','deal']:
            g=pool.get((field,r['lane'],r['d']),{})
            h=[g[s] for s in seats.get((r['method'],r['d']),set()) if s in g]
            for name,v,n in [('base',list(g.values()),int(r['base_n'])),('seat',h,20)]:
                key=name+'_'+field
                check(len(v)==int(r[key]) and (not v)==(not r[key+'_c']),'event count')
                if v:check(abs(sum(v)/n-Decimal(r[key+'_c']))<Decimal('1e-12'),'weight')
    check(len(jumps)==len(set((r['sid'],r['d']) for r in jumps))==88,'jumps')
    for r in jumps:
        a,b,c=map(Decimal,[r['op1'],r['close1'],r['op2']])
        check(abs(b/a-1-Decimal(r['intraday']))<Decimal('1e-12') and
              abs((c-b)/a-Decimal(r['gap']))<Decimal('1e-12'),'legs')
    return rows('五榜影响')

if __name__=='__main__':
    guard(DEST,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        pins=load(db)
        if not DEST.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                details(db,td,pins)
                compare(db,td)
                summary=verify(td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,grade='C',formal=False,summary=summary,
                    note='行业代码只恢复有双向配对的价格诊断。并购按原件金额情景单列，未证实结算，不填入价格。日内与隔夜按原始可计部分拆分，均以买入开盘为分母。',
                    files={p.name:sha(p) for p in td.iterdir()}))
                guard(DEST)
                td.rename(DEST)
        doc=read(DEST/'复验.json')
        check(all(sha(DEST/k)==v for k,v in doc['files'].items()) and
              all(sha(Path(k))==v for k,v in doc['pins'].items()) and verify(DEST)==doc['summary'],'readback')
        print(DEST,sha(DEST/'复验.json'))
        print((DEST/'五榜影响.csv').read_text())

