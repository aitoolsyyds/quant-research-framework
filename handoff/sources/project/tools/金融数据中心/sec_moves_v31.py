"""Freeze issuer hints and reopen issuer disclosures for all reviewed action windows."""
import csv, json, zipfile, re, html
from collections import defaultdict
from datetime import date
from center import O
from study_v31 import study, M, PINS, Path, sha, read, pin, check, guard, write, TemporaryDirectory
from diagnostic_v31 import source
from kibot_reference import BRANCH

A=O/'02_标准化数据/actions/20261213-r1/manifest.json'
T=O/'02_标准化数据/tickers/20261213-r1/manifest.json'
N=O/'01_原始数据源/SEC/财务报表数据集/披露附注'
CF=BRANCH/'raw/companyfacts.zip'
PRE=M/'V3.1研究输入/b6b381a2e7af2632/前20变化与公司行动.json'
PINS.update({A:'d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254',
             T:'0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8',
             PRE:'6e0bec5584933c2a095cf69792a93ab82275788082bbea4d4c26ab382a43b5d8',
             CF:'5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e'})
# Same TSV extraction and target keys, independent of downstream SQL changes.
KEY='dbbd00028b32ef74'
SPLIT=re.compile(r'\b(?:reverse[ -]+(?:common[ -]+)?(?:stock[ -]+|share[ -]+)?split|stock[ -]+split|share[ -]+(?:split|consolidation)|split[ -]+of[ -]+(?:its|our|the)|ADS[ -]+ratio)\b',re.I)


def extract(file,dates):
    filings={}
    hints=[]
    symbols=set()
    with zipfile.ZipFile(file) as z:
        with z.open('sub.tsv') as f:
            for row in csv.DictReader((line.decode('utf-8-sig') for line in f),delimiter='\t',quoting=csv.QUOTE_NONE):
                cik=int(row['cik'])
                if cik not in dates:
                    continue
                filed=date.fromisoformat(row['filed'].strip())
                if any(-30<=(filed-d).days<=210 for d in dates[cik]):
                    filings[row['adsh']]=[cik,row['filed'],row['form'],row['name']]
        if not filings:
            return [],[],[]
        ids={k.encode() for k in filings}
        with z.open('txt.tsv') as stream:
            check(stream.readline().strip().endswith(b'context\tvalue'),'notes schema')
            for i,line in enumerate(stream,2):
                if line[:20] not in ids:
                    continue
                parts=line.rstrip(b'\r\n').split(b'\t',19)
                check(len(parts)==20 and parts[0] in ids,'key')
                acc=parts[0].decode()
                tag=parts[1].decode()
                txt=html.unescape(parts[-1].decode()).strip()
                if tag=='TradingSymbol':
                    symbols.add((acc,txt))
                if 'split' not in txt.lower() and 'consolidation' not in txt.lower() and 'ratio' not in txt.lower():
                    continue
                txt=' '.join(txt.split())
                for m in SPLIT.finditer(txt):
                    hints.append([acc,i,tag,m.start(),txt[max(0,m.start()-230):m.end()+235]])
    return [[k,*v] for k,v in sorted(filings.items())],sorted([list(x) for x in symbols]),hints


def partition(period,dates):
    rc=N/period/'来源.json'
    z=N/period/'原包.zip'
    pin(rc,sha(rc))
    meta=read(rc)
    check(meta['url']=='https://www.sec.gov/files/dera/data/financial-statement-notes-data-sets/'+period+'_notes.zip','SEC path')
    pin(z,meta['sha256'])
    dest=M/'V3.1研究输入'/('SEC窗口分区-'+KEY)
    guard(dest,6<<30)
    dest.mkdir(exist_ok=True)
    data=dest/(period+'.json')
    stamp=dest/(period+'.sha256')
    if not stamp.exists():
        out=dict(period=period,package=sha(rc),rows=extract(z,dates))
        with TemporaryDirectory(dir=dest) as temp:
            tmp=Path(temp)/data.name
            write(tmp,out)
            if data.exists():
                check(sha(data)==sha(tmp),'restart divergence')
            else:
                tmp.rename(data)
            h=Path(temp)/stamp.name
            h.write_text(sha(data))
            h.rename(stamp)
    pin(stamp,sha(stamp))
    pin(data,stamp.read_text())
    res=read(data)
    check(res['package']==sha(rc) and res['period']==period,'changed source')
    print(period,[len(a) for a in res['rows']],flush=True)
    return res['rows']


def prepare(db):
    q=db.execute
    source(db,PRE,'同代码窗口内公司行动','b')
    for m,name in [(A,'actions0'),(T,'master0')]:
        db.read_parquet([pin(Path(p),h) for p,h in read(m)['files'].items()]).create_view(name)
    q("""create temp table legs as with g as (select ticker,id,dt,action,value,count(*) instances from b
        where action in ('split','adrratiosplit') group by all)
        select g.*,t.name,nullif(regexp_extract(secfilings,'CIK=([0-9]+)',1),'')::bigint cik from g left join master0 t
        on 'SHARADAR:'||t.permaticker=g.id and g.ticker=t.ticker and t."table"='stocks'""")
    check(q('select count(*),count(distinct cik),count(distinct(ticker,dt)),sum(instances) from legs').fetchone()==(338,281,337,2848),'target')
    q("""create temp table target as select ticker,id,dt,name,cik,max(instances) instances,count(*) components,
       string_agg(action,'+' order by action) action,if(count(*)=1,min(value),null) factor from legs group by all""")
    check(q("select ticker from target where components>1").fetchall()==[('CD',)],'mixed event')
    q("""create temp table codes as with h as (select t.id,t.dt,date::date eff,
         min(contraticker) filter(where a.action='tickerchangefrom') prior_symbol,
         min(contraticker) filter(where a.action='tickerchangeto') new_symbol,
         countif(a.action='tickerchangefrom') n1,countif(a.action='tickerchangeto') n2
         from target t join actions0 a on t.ticker=a.ticker and a.date::date>t.dt and a.action in ('tickerchangefrom','tickerchangeto')
         group by all)
         select * from h""")
    chains=defaultdict(list)
    for sid,dt,eff,prior,new,n1,n2 in q('select * from codes order by eff desc').fetchall():
        chains[sid,dt].append((prior,new,n1,n2))
    dates=defaultdict(set)
    names=[]
    for sid,sym,dt,cik in q('select id,ticker,dt,cik from target').fetchall():
        if cik is not None:
            dates[cik].add(dt)
        cur=sym
        for old,new,n1,n2 in chains[sid,dt]:
            if n1!=1 or n2!=1 or new!=cur or not old or old=='N/A':
                cur=None
                break
            cur=old
        names.append((sid,dt,cur,len(chains[sid,dt])))
    q('create temp table alias0(id varchar,dt date,candidate varchar,steps int)')
    db.executemany('insert into alias0 values (?,?,?,?)',names)
    facts=[]
    with zipfile.ZipFile(CF) as z:
        for cik,days in sorted(dates.items()):
            path=f'CIK{cik:010}.json'
            if path not in z.NameToInfo:
                continue
            obj=json.loads(z.read(path))
            check(int(obj['cik'])==cik,'facts cik')
            for tag,values in obj['facts'].get('us-gaap',{}).items():
                if 'splitconversionratio' not in tag.lower():
                    continue
                for unit,series in values['units'].items():
                    for r in series:
                        d=date.fromisoformat(r['end'])
                        if any(abs((d-k).days)<=7 for k in days):
                            facts.append((cik,tag,unit,r['accn'],r['filed'],d,str(r['val'])))
    files=[]; symbols=[]; hints=[]
    periods=['2018q4']+[f'{y}q{quarter}' for y in range(2019,2026) for quarter in range(1,5)
        if (y,quarter) not in ((2019,1),(2025,4))]+['2025_10','2025_11','2025_12']
    for period in periods:
        f,s,h=partition(period,dates)
        for record in f:
            record[2]=date.fromisoformat(record[2])
        for dst,rows in [(files,f),(symbols,s),(hints,h)]:
            dst.extend([[period,*r] for r in rows])
    for name,cols,rows in [('docs','period varchar,acc varchar,cik bigint,filed date,form varchar,issuer varchar',files),
        ('symbols','period varchar,acc varchar,symbol varchar',symbols),
        ('hints','period varchar,acc varchar,ordinal int,tag varchar,offset0 int,snippet varchar',hints),
        ('facts','cik bigint,tag varchar,unit varchar,acc varchar,filed date,dt date,factor varchar',facts)]:
        q(f'create temp table {name}({cols})')
        if rows:
            db.executemany('insert into '+name+' values ('+','.join('?' for _ in rows[0])+')',rows)
    q("""create temp table trace as with matches as (
        select distinct t.id,t.dt,d.acc,d.period,d.filed,d.form,d.issuer
        from target t join docs d using(cik) where d.filed-t.dt between -30 and 210)
        select m.*,a.candidate,s.symbols,list_contains(s.symbols,a.candidate) match_symbol,
        coalesce(h.n,0) passages from matches m join alias0 a using(id,dt)
        left join (select period,acc,list(distinct symbol order by symbol) symbols from symbols group by all) s using(period,acc)
        left join (select period,acc,count(*) n from hints group by all) h using(period,acc)""")
    q("""create temp table audit as select t.*,a.candidate,a.steps,
        (select count(*) from trace r where r.id=t.id and r.dt=t.dt and passages>0) note_hits,
        (select count(*) from trace r where r.id=t.id and r.dt=t.dt and passages>0 and match_symbol) note_symbol,
        (select count(*) from facts f where f.cik=t.cik and abs(f.dt-t.dt)<=7) numeric_hits,
        'C' research_grade,false released from target t join alias0 a using(id,dt)""")
    counts=q("""select count(*),count(candidate),countif(candidate<>ticker),countif(note_hits>0),
       countif(note_symbol>0),countif(numeric_hits>0),countif(note_hits>0 or numeric_hits>0),countif(released) from audit""").fetchone()
    check(counts[0]==337 and counts[-1]==0,'reopen')
    return dict(columns=['events','symbol_chain','changed','words','words_symbol','numeric','any','released'],
        counts=list(counts),partitions=periods),[('拆股证券沿革与披露索引','audit','id,dt'),('行动原行','legs','id,dt,action'),('更名链','codes','id,dt,eff'),
        ('披露对应','trace','id,dt,period,acc'),('原件定位','hints','period,acc,ordinal,offset0'),('数值线索','facts','cik,dt,acc,tag,factor')]


if __name__=='__main__':
    study(__file__,'拆股事件与SEC原件定位','按永久证券和CIK检索，倒查代码历史。仅作事后验证。2025年底前已有附注原包按申报日[-30,+210]天查文字，缺2019Q1及更早部分。Companyfacts比例按事件前后7天查。提及拆股、符号相同或同CIK都不授予资格。',prepare,'03')
