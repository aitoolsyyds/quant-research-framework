"""04. Compare three representations on each day. Do not import subsequent return labels."""
from opening_basis_v321 import (OUT,REPORT,GRID,RAW,connect,M,check,bind,sha,guard,read,write,
    record,external_output_lock,TemporaryDirectory,Path,csvfile,extract,mask,R,groupby,defaultdict)
from verify_opening_basis_v321 import AUDIT,inputs
from terminal_clauses_v32 import clean,compact
from math import prod
from settlement_index_check import PACKAGE,filings
from zipfile import ZipFile
from terminal_docs_v32 import RAW as SECROOT,verify_doc
HERE=Path(__file__).resolve()
DEST=OUT/('同日开高低收-'+sha(HERE)[:12])
RESULT=DEST/'同日对照.json'
# D007 trading dates. Do not substitute a legal effective date for the first trading date.
cases={'GEVO':('0001392380',{'2015-04-21':15,'2017-01-06':20,'2018-06-04':20}),'TNDM':('0001438133',{'2017-10-10':10}),'ATEC':('0001350653',{'2016-08-25':12}),'IPWR':('0001507957',{'2019-08-20':10}),'PMTS':('0001641614',{'2017-12-20':5})}
# Accession, ratio clause, trading (or after-close legal) clause and the evidence type.
anchors={
'2015-04-21':('0001193125-15-141952','set the reverse stock split ratio at 1-for-15','split-adjusted basis on tuesday, april 21, 2015','已述交易'),
'2017-01-06':('0001193125-17-004580','effect a one-for-twenty reverse split','split-adjusted basis on friday, january 6, 2017','已述交易'),
'2018-06-04':('0001437749-18-011163','effect a one-for-twenty reverse split','split-adjusted basis on monday, june 4, 2018','已述交易'),
'2017-10-10':('0001564590-17-019347','approved the reverse stock split at a ratio of 1-for-10','commencing on october 10, 2017, trading of our common stock will continue','预定交易'),
'2016-08-25':('0001350653-16-000105','effect a 1-for-12 reverse stock split','effective as of 5:00 p.m. eastern time on wednesday, august 24, 2016','仅前日盘后法定生效'),
'2019-08-20':('0001144204-19-040814','set the reverse stock split ratio at one-for-10 (1:10)','anticipated to begin trading on a split-adjusted basis on the nasdaq capital market at the market open on august 20, 2019','预定交易'),
'2017-12-20':('0001104659-17-074867','effect a one-for-five (1-for-5) reverse stock split','began trading on a split-adjusted basis when the market opened on december 20, 2017','已述交易')}
def events(q,td,pins):
    bind(PACKAGE,'6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31',pins)
    check(q("""select ticker,count(*) from a join (select distinct sid,dt from source,
         lateral(values(t1,p1),(t2,p2)) x(dt,p) where freq='short' and horizon=1 and reason='IN_PERIOD'
         and least(r1,r2)<=20 and p=3) using(sid,dt) group by ticker order by 2 desc,1 limit 5""").fetchall()
        ==[('GEVO',54),('TNDM',36),('ATEC',33),('PMTS',24),('IPWR',18)],'scope')
    rows=[]
    with ZipFile(PACKAGE) as z:
        for t,(cik,days) in sorted(cases.items()):
            check(q("""select distinct split_part(secfilings,'CIK=',2) from tickers where ticker=? and "table"='stocks'""",[t]).fetchall()==[(cik,)],'CIK')
            fs={r[0]:r for r in filings(z,cik,'8-K')}
            ev=q("select event_day,step,factor from ev where ticker=? order by event_day",[t]).fetchall()
            check([d for d,_,_ in ev]==sorted(days),'action dates')
            for d,step,f in ev:
                acc,ratio,clause,kind=anchors[d]
                _,form,items,day,period,at,doc,num=fs[acc]
                check(form=='8-K' and '5.03' in items and abs(R(f)-R(1,days[d]))<=R(1,2*10**9),'event')
                rel=str(int(cik))+'/'+acc.replace('-','')+'/'+doc
                h=verify_doc(rel)
                p=SECROOT/rel
                bind(p,h['sha256'],pins)
                bind(Path(str(p)+'.json'),h['receipt'],pins)
                text=compact(clean(p.read_text(errors='replace'))).lower()
                check(ratio in text and clause in text and 'common stock' in text,'clauses '+t)
                rows.append([t,cik,d,days[d],f,step,kind,day,at,acc,text.index(ratio),text.index(clause),
                    'https://www.sec.gov/Archives/edgar/data/'+rel,h['sha256']])
    csvfile(td/'合股原件.csv',['代码 CIK D007日 每股对应原股数 供应商比例 原比较 日期依据 申报日 接收UTC 申报号 比例文字位置 日期文字位置 原件 SHA256'.split()]+rows)
    check(len(rows)==7,'coverage')

def analyze(db,td,pins):
    q=db.execute
    from opening_basis_v321 import TICK
    paths=[bind(Path(k),v,pins) for k,v in read(TICK)['files'].items()]
    db.read_parquet(paths,hive_partitioning=False).create_view('tickers')
    events(q,td,pins)
    splits=defaultdict(list)
    for t,d,f in q("select ticker,event_day,factor from ev order by ticker,event_day").fetchall():
        splits[t].append((d,R(f)))
    work=q("""select a.sid,a.dt,a.ticker,a.split_row,a.raw_row,a.raw_residual,a.open_exact,a.primary_zero,
         s.open,s.high,s.low,s.close,s.closeunadj from a join s on a.ticker=s.ticker and a.dt::varchar=s.date order by 3,2,1""").fetchall()
    check(len(work)==21165,'unique input')
    cols='sid dt ticker shared_scale volume_consistent nominal_open nominal_ohl raw_close adjusted_close round_cent exact_ratio open_near exact_open issuer_split zero_primary'.split()
    rows=[]
    for t,b in groupby(work,lambda r:r[2]):
        files=[RAW.parent/m/(t+'.csv') for m in ('split','raw')]
        sp,raw=[p.read_bytes().splitlines() for p in files]
        for sid,dt,_,i,j,bits,exact,zero,*bars in b:
            day=str(dt)
            x=list(map(R,bars[:4]))
            y,z=extract(sp,i,day),extract(raw,j,day)
            v,w=R(sp[i-1].decode().split(',')[-1]),R(raw[j-1].decode().split(',')[-1])
            check(min(y+z+[v,w])>0,'quotes')
            nominal=prod((f for d,f in splits[t] if d>day),start=R(1))
            check(mask([a*nominal for a in x],z)==bits and exact==(x[0]*nominal==z[0]),'earlier computation')
            # Can a single unknown scale put all four raw fields within half a cent?
            lo=max((a-R(1,200))/b for a,b in zip(y,z))
            hi=min((a+R(1,200))/b for a,b in zip(y,z))
            joint=lo<=hi
            # Allow at most one adjusted share of volume rounding, independently of price agreement.
            vol=joint and (v-1)*lo<=w<=(v+1)*hi
            ratio=nominal
            issued=t in cases and any(d>day for d in cases[t][1])
            if issued:ratio=R(1,prod(n for d,n in cases[t][1].items() if d>day))
            open_gap=abs(x[0]*ratio-z[0])
            rows.append([sid,day,t,joint,vol,not(bits&1),not(bits&7),
                abs(R(bars[4])-z[3])*100<=z[3],abs(x[3]-y[3])*100<=y[3],
                abs(y[0]*z[3]-z[0]*y[3])*200<=z[3],str(ratio) if issued else '',
                open_gap*100<=z[0],not open_gap,issued,zero])
    csvfile(td/'三组价格对照.csv',[cols]+rows)
    db.read_csv(str(td/'三组价格对照.csv'),header=True,all_varchar=False,sample_size=-1).create_view('calc')
    q("""create temp table shorts as select sid,dt,bool_or(reason='IN_PERIOD' and horizon=1) primary_period,
        bool_or(reason='IN_PERIOD' and horizon=1 and least(r1,r2)<=20) front
        from source,lateral(values(t1,p1),(t2,p2)) j(dt,p) where freq='short' and p=3 group by all""")
    q("""create temp view detail as select *,shared_scale and nominal_ohl and not raw_close and adjusted_close and not zero_primary pattern_match
        from calc join shorts using(sid,dt)""")
    check(q("select count(*),count(distinct (sid,dt)),countif(primary_period),countif(front) from detail").fetchall()
          ==[(18836,18836,11890,595)],'short')
    q("""copy (select * from detail where front order by ticker,dt,sid) to ? (format csv,header)""",[str(td/'短线前20主期限.csv')])
    out={}
    for title,cond in [('各期短线','true'),('主期限','primary_period'),('主期限前20','front'),('五股前20','front and issuer_split')]:
        out[title]=list(q("""select count(*),countif(shared_scale),countif(volume_consistent),
          countif(nominal_open),countif(nominal_ohl),countif(not raw_close),countif(adjusted_close),
          countif(round_cent),countif(pattern_match),countif(open_near),countif(exact_open),countif(zero_primary)
          from detail where """+cond).fetchall()[0])
    return out

if __name__=='__main__':
    guard(DEST,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        td=Path(tmp)
        pins=inputs(db)
        bind(AUDIT,'2a8a957839b31e3685e177b4bc2cf96b7806c363c1ae13e06c67559f50cd7407',pins)
        stats=analyze(db,td,pins)
        proof=dict(files={p.name:sha(p) for p in td.iterdir()},pins=pins,code=sha(HERE),summary=stats,
           columns='总数 同日四价共用倍率 同倍率量价 原价开盘一致 原价开高低一致 原价收盘分歧 复权收盘相符 按收盘倍率半美分内 模式符合 指定合股比例后开盘相符 指定合股比例后开盘完全相同 主源零量'.split(),
           notes='比较阈值沿用1%。指定比例只替换五股合股分数供对照，其他沿用D007。原价口径为主源按后续行动折回对参考原价，原价收盘直接比较。模式要求主源有量、参考四价可共用倍率、原价开高低相符但收盘分歧、复权收盘相符。不推断供应商算法、历史可用性或成交。未更正。',
           returns_read=False,formal=False,labels_released=0,applied=0)
        write(td/RESULT.name,proof)
        if not DEST.exists():td.rename(DEST)
        check(read(RESULT)==proof and all(sha(DEST/k)==h for k,h in proof['files'].items()),'artifacts')
        record('04',RESULT)
        print(RESULT,sha(RESULT),stats)

