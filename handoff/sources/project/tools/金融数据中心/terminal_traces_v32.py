"""Terminal observations. Name-only regulator reports do not prove identity or tradeability."""
from pathlib import Path
from collections import defaultdict
from decimal import Decimal
from bisect import bisect_right
from tempfile import TemporaryDirectory
import csv,gzip
from normalize import connect
from center import M,guard,write,check,sha,read,external_output_lock
from trial_v32 import task_check,record,csvfile
from label_evidence_v32 import STOCK,EVENTS,PINS,pin
from terminal_docs_v32 import ARCH,LINKS,DIGEST
from settlement_reports import ROOT as TAPE,CAL,URL,FILES,BIND,INDEX as SNAP
from terminal_links_v32 import table
from research_gp_packages import persist
SCRIPT=Path(__file__).resolve()
OUT=ARCH/('末日交易-'+sha(SCRIPT)[:12])
REPORT=OUT/'末日成交与后续报送.json'

def setup(db):
    pins={}
    for p,h in [(LINKS,DIGEST),(STOCK,PINS[STOCK]),(EVENTS,PINS[EVENTS]),(CAL,BIND[CAL]),
          (FILES/'区间.json',BIND[FILES/'区间.json']),(SNAP,'55877e5ddd260948a2ef6bab597f2d174e257e96991edcec1d96e9d15ac8cfaf')]:
        pin(pins,p,h)
    for name,alias in [('前20末日映射','seats'),('证券末日','endings'),('报送线索','old')]:
        f=ARCH/(name+'.parquet')
        db.read_parquet(pin(pins,f,read(LINKS)['files'][f.name])).create_view(alias)
    p=FILES/'periods.parquet'
    db.read_parquet(pin(pins,p,read(FILES/'区间.json')['files'][p.name])).create_view('hist')
    for manifest,alias in [(STOCK,'prices'),(EVENTS,'actions')]:
        paths=[pin(pins,p,h) for p,h in read(manifest)['files'].items()
               if manifest==EVENTS or any('/year='+str(y)+'/' in p for y in range(2015,2027))]
        db.read_parquet(paths,hive_partitioning=False).create_view(alias)
    q=db.execute
    q("""create temp table targets as select sid,ticker,last_d,priority,seats from endings where seats>0""")
    q("""create temp table ev as select t.sid,t.ticker,t.last_d,a.action,a.date::date d,a.contraticker,a.contraname
        from targets t join actions a using(ticker) where a.action in ('exchangeto','tickerchangeto','exchangefrom','tickerchangefrom')
          and abs(date_diff('day',t.last_d,a.date::date))<=7""")
    q("""create temp table names0 as select distinct sid,last_d,ticker,symbol_hint from targets t join hist h using(ticker)
        where h.security_id='SHARADAR:'||t.sid::varchar and t.last_d::varchar between h.valid_from and h.valid_to
          and coalesce(h.symbol_hint,'') not in ('','N/A')""")
    q("""create temp table bar as select sid,last_d,volume::double=0 zero_volume,volume::double>0 positive_volume,
         open::double=high::double and open::double=low::double and open::double=close::double flat_day,
         open::double>0 and open::double between low::double and high::double open_in_range
       from targets join prices using(ticker) where last_d::varchar=date""")
    check(q('select count(*),count(distinct sid) from bar').fetchall()==[(450,450)],'daily join')
    return pins

def trace(db,pins):
    with gzip.open(CAL,'rt') as fh:days=[r['session_date'] for r in csv.DictReader(fh)]
    check(days==sorted(set(days)),'calendar')
    names=defaultdict(set)
    q=db.execute
    for sid,t in q('select sid,symbol_hint from names0').fetchall():names[sid].add(t)
    files=read(SNAP)['files']
    lookup=defaultdict(lambda:defaultdict(set))
    for sid,last in q('select sid,last_d from targets order by sid').fetchall():
        i=bisect_right(days,str(last))
        check(days[i-1]==str(last),'calendar date')
        for d in days[i-1:i+20]:
            for symbol in names[sid]:lookup[d][symbol].add(sid)
    available=[];hits=[]
    for d,syms in sorted(lookup.items()):
        for market in ['FORF','CNMS']:
            day=d.replace('-','')
            f=TAPE/(market+'shvol'+day+'.txt')
            m=f.with_suffix('.json')
            prior=files.get(d,{}).get(market)
            if prior:check(f.exists() and m.exists() and sha(m)==prior,'regulator source')
            ok=f.is_file() and m.is_file()
            available.extend((s,d,market,c,len(v),ok) for c,v in syms.items() for s in v)
            if not ok:continue
            meta=read(m)
            check(meta['url']==URL+f.name,'regulator link')
            pin(pins,m,sha(m))
            pin(pins,f,meta['sha256'])
            lines=f.read_bytes().decode('ascii').splitlines()
            check(lines[0]=='Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market'
                and int(lines[-1].split('|')[0])==len(lines)-2,'file structure')
            seen=set()
            for line,row in enumerate(lines[1:-1],2):
                dt,c,sv,se,total,venue=row.split('|')
                check(dt==day and c not in seen and (venue=='O')==(market=='FORF'),'regulator row')
                seen.add(c)
                if c in syms:
                    for sid in sorted(syms[c]):hits.append((sid,d,market,c,line,Decimal(total)>0))
    table(db,'tested','sid bigint,d date,facility varchar,code varchar,candidates int,available boolean',available)
    table(db,'hits','sid bigint,d date,facility varchar,code varchar,line0 int,positive boolean',hits)
    return len(available),len(hits)

def classify(db):
    q=db.execute
    q("""create temp table detail as with seen as (
        select sid,count(distinct code) codes,count(distinct d) filter(where available and d>last_d and facility='FORF') otc_days,
         count(distinct d) filter(where available and d>last_d and facility='CNMS') cnms_days,
         min(d) filter(where positive and facility='FORF' and d>last_d) otc_hit,
         min(d) filter(where positive and facility='CNMS' and d>last_d) cnms_hit,
         bool_or(candidates>1) shared_symbol from tested join bar using(sid)
           left join hits using(sid,d,facility,code) group by sid),
       acts as (select sid,min(d) filter(where action='exchangeto' and contraname='OTC') otc_change,
         min(d) filter(where action='tickerchangeto') name_change from ev group by sid)
       select t.*,b.zero_volume,b.positive_volume,b.flat_day,b.open_in_range,s.* exclude(sid),a.* exclude(sid),
          false identity_verified,false payment_verified,false eligible
       from targets t join bar b using(sid,last_d) left join seen s using(sid) left join acts a using(sid)""")
    q("""create temp table windows0 as select s.signal_day,s.branch,s.horizon,s.pos,s.sid,s.start_d,s.stop_d,s.stage,
          t.* exclude(sid),t.otc_hit<s.stop_d otc_before_exit,t.cnms_hit<s.stop_d cnms_before_exit from seats s
          join detail t on s.sid=t.sid and s.last_d=t.last_d where s.stage<>'NO_CALENDAR'""")
    check(q('select count(*),count(distinct(branch,pos,horizon,signal_day)),countif(eligible) from windows0').fetchall()==[(4670,4670,0)],'all seats')
    # Verify same-code leads previously observed in this scope, accounting for differences in dates and name hints.
    check(q("select count(*) from old join tested using(sid,d,facility,code) where available").fetchall()[0][0]>0,"old comparison")
    check(not q("""select 1 from old join tested using(sid,d,facility,code) anti join hits
        using(sid,d,facility,code,line0,positive) where available limit 1""").fetchall(),'existing report')
    return [list(r) for r in q("""select stage,count(*),countif(zero_volume),countif(flat_day),
        countif(otc_change is not null),count(*) filter(where otc_before_exit),count(*) filter(where cnms_before_exit),countif(codes is null),
        countif(otc_days=0) from windows0 group by 1 order by 1""").fetchall()]

def run():
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        guard(OUT,4<<30)
        pins=setup(db)
        expected,hits=trace(db,pins)
        stats=classify(db)
        q=db.execute
        aggregate=list(q("""select count(*),countif(otc_change is not null),countif(otc_hit is not null),
           countif(otc_change is not null and otc_hit is not null),countif(codes is null),countif(shared_symbol),
           countif(otc_days=0),countif(otc_days=20) from detail""").fetchall()[0])
        check(aggregate[0]==450,'securities')
        proof=[]
        # Re-read original line references independently, including end day.
        for d,k,code,n,pos in q('select distinct d,facility,code,line0,positive from hits order by d,facility,line0').fetchall():
            p=TAPE/(k+'shvol'+d.strftime('%Y%m%d')+'.txt')
            with p.open('rt',encoding='ascii') as src:
                row=next(r for j,r in enumerate(csv.reader(src,delimiter='|'),1) if j==n)
            check(row[:2]==[d.strftime('%Y%m%d'),code] and (Decimal(row[4])>0)==pos,'row')
            proof.append((d,k,code,n))
        registry=[('后续报送','hits','sid,d,facility,code,line0'),('查找范围','tested','sid,d,facility,code'),
            ('末日观察','detail','sid'),('各窗口日期','windows0','signal_day,branch,horizon,pos'),('交易所与代码变化','ev','sid,d,action,contraticker,contraname')]
        body=dict(pins=pins,version=sha(SCRIPT),searches=expected,hits=hits,verified_lines=len(proof),stats=stats,
           columns=['stage','windows','zero_last_volume','flat_last_day','otc_transfer_hint','otc_before_exit','cnms_before_exit',
             'no_code','no_post_otc_file'],aggregate=aggregate,fields=['ids','transfer','otc_hit','both','missing_name',
             'shared_search','no_otc_files','full_20_otc_files'],eligible=False,returns_read=False,
           scope='以末日历史代码查末日和随后最多20个交易日可用FINRA报送。含名称线索多重的情况。末日成交量不代表正常开盘可成交。同名报送不证明身份、价格或结算。无文件或无报送不得视作证券归零。')
        with TemporaryDirectory(dir=ARCH) as td:
            td=Path(td)
            h=persist(db,td,registry)
            f=td/'末日及转场排查.csv'
            csvfile(f,[['永久号','主档代码线索','最后报价','涉及前20窗口','末日零量','末日四价相同','场外转场线索','末日后首个同码场外报送线索','可查场外报送日数','所查代码数','同码多主体','已核连续性']]+
              q("""select sid,ticker,last_d,seats,zero_volume,flat_day,otc_change,otc_hit,otc_days,codes,shared_symbol,identity_verified
                from detail order by seats desc,sid""").fetchall())
            h[f.name]=sha(f)
            body['files']=h
            if not OUT.exists():
                write(td/REPORT.name,body)
                td.rename(OUT)
            else:
                for name,t,_ in registry:
                    f=OUT/(name+'.parquet')
                    db.read_parquet(str(f)).create_view('again',replace=True)
                    for x,y in [(t,'again'),('again',t)]:
                        check(not q(f'select * from {x} except all select * from {y} limit 1').fetchall(),'replay')
                    h[f.name]=sha(f)
        check(read(REPORT)==body and all(sha(OUT/k)==v for k,v in h.items()),'readback')
        record('04',REPORT)
        print(REPORT,sha(REPORT),aggregate,stats)
if __name__=='__main__':run()
