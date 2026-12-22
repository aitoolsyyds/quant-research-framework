"""Verify the Q07 volume exceptions from vendor CSV and direct annual price files."""
from collections import defaultdict,Counter
from decimal import Decimal
import datetime,hashlib
from volume_modes import (OUT as INPUT,REPORT as BASE,MANUAL,MODES,REF,CROSS,TAPE,add,
    M,V,PLAN,WORK,RULE,guard,check,sha,read,external_output_lock,connect,Path,persist,TemporaryDirectory,save_new,POLICY)
from kibot_reference import BRANCH,LEDGER
from quote_check import BITS
from evidence import acquisition
SCRIPT=Path(__file__)
OUT=WORK/'V2.2成交量分区独立复验'/sha(SCRIPT)[:16]
REPORT=OUT/'核验.json'
H='b7631e3a01e6b5ad5c1dc7b66f914158006ad70d528786817a6d01f470b0730f'
def inputs(db):
    pins={str(SCRIPT):sha(SCRIPT)}
    add(pins,BASE,H)
    b=read(BASE)
    c=INPUT/'规则与范围.json'
    add(pins,c,b['binding'])
    check(read(c)['policy']==POLICY and b['plan']==sha(PLAN) and b['manual']==sha(MANUAL) and b['version']==RULE and b['snapshot']==V,'配置')
    flags={};books={}
    for f,h in b['source'].items():
        p=Path(f)
        add(pins,p,h)
        if p.name!='回执.json':continue
        a=read(p)
        for k,h in a['source'].items():add(pins,Path(k),h)
        files=a['files'];file=p.parent/'零量与对照.parquet'
        add(pins,file,files[file.name])
        check(a['id'] not in books,'重复')
        books[a['id']]=(a,file)
    check(len(books)==len(read(c)['jobs'])==60,'分区')
    for t in ('stocks','funds'):
        a=next(Path(k) for k in pins if k.endswith('/十进制重放.json') and '/'+t+'/' in k)
        flags[t]=read(a)['groups']
    db.read_parquet([str(f) for _,f in books.values()],filename=True).create_view('rawkeys')
    db.execute("""create view diag as select *,split_part(regexp_extract(filename,'([^/]+)/[^/]+$',1),'-',1) product from rawkeys""")
    return pins,books,flags,read(c)['jobs']
def decode(raw):
    cells=raw.split(b',')
    check(len(cells)==6,'CSV')
    m,d,y=map(int,cells[0].split(b'/'))
    day=datetime.date(y,m,d).isoformat()
    o,h,l,c,v=map(Decimal,(x.decode('ascii') for x in cells[1:]))
    ok=l>0 and l<=c<=h and l<=o<=h and v>=0 and int(v)==v
    return day,('I' if not ok else 'P' if v else 'Z'),cells[-1].decode('ascii')
def replay(db,pins):
    src=read(REF)
    add(pins,LEDGER,src['ledger'])
    rows=Counter()
    for mode in MODES:
        sources=src['sources'][mode]
        bysymbol=defaultdict(dict)
        req=db.execute("""select distinct ticker,date from diag where modes!='AAA' or ticker in (select unnest(?))""",[list(sources)]).fetchall()
        for sym,d in req:bysymbol[sym][d[5:7]+'/'+d[8:]+'/'+d[:4]]=d
        stream=[]
        for j,(symbol,meta) in enumerate(sources.items()):
            if j%500==0:guard(OUT,3<<30)
            f=BRANCH/'raw/kibot'/mode/(symbol+'.csv')
            buf=f.read_bytes()
            check(len(buf)==meta['bytes'] and hashlib.sha256(buf).hexdigest()==meta['sha256'],'CSV 摘要')
            keys={s.encode():day for s,day in bysymbol.get(symbol,{}).items()}
            full=meta['zero_volume_rows'] or meta['ohlcv_invalid_rows']
            rows['files']+=1;rows['vendor_rows']+=meta['rows']
            if not keys and not full:continue
            lines=buf.removeprefix(b'\xef\xbb\xbf').splitlines()
            check(len(lines)==meta['rows'],'文件记录数')
            zero=invalid=0
            for i,line in enumerate(lines,1):
                if not full and line[:10] not in keys:continue
                day,kind,v=decode(line)
                if kind=='I':invalid+=1
                if Decimal(v)==0:zero+=1
                if kind!='P' or line[:10] in keys:stream.append((symbol,day,i,kind,v))
            if full:check((zero,invalid)==(meta['zero_volume_rows'],meta['ohlcv_invalid_rows']),'原文异常总数')
        print(mode,len(stream),flush=True)
        cols=[list(x) for x in zip(*stream)]
        db.execute(f"""create temp table csv_{mode} as select unnest(?) ticker,unnest(?) as date,
            unnest(?) line,unnest(?) kind,unnest(?) size0""",cols)
        check(db.execute(f"select count(*),count(distinct(ticker,date)) from csv_{mode}").fetchall()[0]==(len(stream),len(stream)),'重复')
    db.execute("""create temp table original as select ticker,date,r.line raw_row,s.line split_row,f.line full_row,
        coalesce(r.kind,'A')||coalesce(s.kind,'A')||coalesce(f.kind,'A') modes,r.size0 raw_vol,s.size0 split_vol,f.size0 full_vol
        from csv_raw r full join csv_split s using(ticker,date) full join csv_full f using(ticker,date)""")
    check(not db.execute("""select ticker from diag d left join original o using(ticker,date)
        where coalesce(o.modes,'AAA')!=d.modes or o.raw_row is distinct from d.raw_row or
        o.split_row is distinct from d.split_row or o.full_row is distinct from d.full_row limit 1""").fetchall(),'原始行与方向')
    return dict(rows)
def coverage(db,pins,books,flags,jobs):
    proof=acquisition()['tables']
    total=Counter()
    q=db.execute
    for j in jobs:
        a,f=books[j['id']]
        t=j['dataset'];year=Path(j['input']).parent.name[5:]
        x=flags[t][year]
        check(j['input'] in a['source'] and j['expected_sha256']==pins[j['input']],'主表')
        db.read_parquet(j['input'],hive_partitioning=False).create_view('s',replace=True)
        db.read_parquet(str(f)).create_view('z',replace=True)
        check(q("""select count(*),count(distinct (ticker,date)),
           countif(volume::double=0),countif(volume::double=0 and low::double!=high::double),
           countif(volume::double>0 and volume::double<1),
           countif(volume::double!=trunc(volume::double)) from s""").fetchall()[0]==tuple(a['stats'][k] for k in
           ['rows','distinct_keys','zero','zero_moving','subunit','fractional']),'分区数值')
        check(a['stats']['rows']==x['rows'] and
          a['stats']['zero']==sum(v for k,v in x['flags'].items() if int(k)&16),'原件数量')
        check(not q("""select ticker from s left join original o using(ticker,date) left join z using(ticker,date)
          where (s.volume::double=0 or contains(o.modes,'Z') or contains(o.modes,'I')) and (z.ticker is null or z.control_row)
          limit 1""").fetchall(),'漏查')
        check(q("""select count(*),countif(s.ticker is null or s.volume!=z.volume or z.primary_zero!=(s.volume::double=0)),
           countif(z.control_row),countif(not z.control_row and not z.primary_zero and not (contains(modes,'Z') or contains(modes,'I')))
           from z left join s using(ticker,date)""").fetchall()[0]==(a['stats']['indexed'],0,1,0),'多查')
        total[t]+=x['rows']
    check(all(proof[t]['rows']==n for t,n in total.items()) and len(total)==2,'总量')
    return dict(total)
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,books,flags,jobs=inputs(db)
        stats=replay(db,pins)
        stats.update(coverage(db,pins,books,flags,jobs))
        db.read_parquet([str(TAPE/str(i)/'逐键.parquet') for i in range(1,5)]).create_view('refs')
        q=db.execute
        check(not q("""with tape as (select symbol ticker,d as date,count(*) n,
            count(*) filter(feed='CNMS' and reported::double>0) c,count(*) filter(feed='FORF' and reported::double>0) f
            from refs group by 1,2) select 1 from diag left join tape using(ticker,date) where (c>0) is distinct from cn or
            (f>0) is distinct from otc limit 1""").fetchall(),'日报方向')
        q("""create temp table cases as select d.product,d.ticker,d.date,d.permaticker,d.identity_hint,d.volume,
           d.primary_zero,d.zero_moving,d.modes,o.raw_vol,o.split_vol,o.full_vol,d.raw_row,d.split_row,d.full_row,d.cn,d.otc,d.control_row,
           if(primary_zero,contains(d.modes,'P'),contains(d.modes,'Z')) different_zero,
           different_zero and d.modes[2]!=if(primary_zero,'P','Z') new_signal,
           contains(d.modes,'Z') and contains(d.modes,'P') vendor_conflict,
           if(primary_zero,coalesce(cn or otc,false),false) positive_report,
           false eligible from diag d left join original o using(ticker,date) where d.modes!='AAA' or cn or otc""")
        q("""create temp table samples as select product,ticker,date,primary_zero,zero_moving,modes,cn,otc,control_row
           from diag qualify row_number() over (partition by product,left(date,4),primary_zero,zero_moving,modes,cn,otc,control_row
             order by ticker,date)=1""")
        for t in ('stocks','funds'):
            expected=read(BASE)['stats'][t]
            counts=q("""select count(*),countif(new_signal),countif(different_zero),countif(vendor_conflict),
              countif(positive_report),countif(positive_report and modes='AAA'),countif(control_row) from cases where product=?""",[t]).fetchall()[0]
            check(counts[1:]==tuple(expected[k] for k in ('new_signal','different_zero','same_vendor_divergence','positive_report_zero','positive_report_zero_no_kibot','controls')),'方向复核')
            stats[t+'_cases']=counts[0]
        stats['sample_keys']=q('select count(*) from samples').fetchall()[0][0]
        stats['partitions']=len(jobs)
        files=persist(db,Path(tmp),[('异常和对照','cases','product,ticker,date'),('分层样本','samples','product,ticker,date')])
        for name,h in files.items():
            p=OUT/name
            if not p.exists():(Path(tmp)/name).rename(p)
            check(sha(p)==h,'输出变化')
        check(all(sha(Path(p))==h for p,h in pins.items()),'来源更新')
        print(REPORT,save_new(REPORT,dict(source=pins,stats=stats,files=files,version=RULE,snapshot=V,plan=sha(PLAN),
          manual=sha(MANUAL),policy=POLICY,eligible=False,applied=False)),stats,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'成交量独立复查.lock'):run()
