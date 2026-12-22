"""Freeze the pre-tagged historical listing evidence, including missing documents and pool exclusions."""
from collections import Counter
from datetime import datetime
import json,re
from tempfile import TemporaryDirectory
from zipfile import ZipFile
from publication_index import (ANCHOR,PINS,TIME,WORK,M,V,RULE,PLAN,MANUAL,Path,connect,guard,external_output_lock,
    save_new,pin,sha,check,read,persist,POLICY as BASE)
from research_panel import FILES
from research_span import MASTER
from window_exceptions import RAW
from research_venue import PACKAGE,RECEIPT
SCRIPT=Path(__file__)
OUT=WORK/'V2.2早期市场依据'/sha(SCRIPT)[:16]
DOC=OUT/'早期观察与来源.json'
ANNUAL=('10-K','10-K/A','10-KT','10-KT/A','20-F','20-F/A','40-F','40-F/A')
POLICY=dict(BASE,目标='重建证券场所标签出现前的历史证据范围。按原观察反查当期之前的年报与修订，不通过今日市场推算。',
 范围='2015–2018 原日月观察及池外待核，2013–2018 年原申报和登记索引。观察不因缺主体、缺原件或无登记而过滤。',
 输入='冻结的观察定位、交易时钟、证券区间、主档、SEC 原始申报目录及 submissions 批量归档。',
 判断规则='主档CIK仅定位。按申报号及主体去重网页与完整文本。年报与修订均列入应有清单，缺件不回退至旧版。相同主体、同名或同代码均不足以证明历史关系。',
 输出='全键与时钟分母、完整登记、候选原文清单。按申报号追溯文件，不据证券名称猜测。',
 独立验收='按原始包的文件名与申报号重新提取，核对主文、受理、市场、时间、类股及全部观察分母。',
 业务边界='可用时钟及区间不随历史报告单点证据延伸，不以原始受理代替真实公布，保留前身、同一主体多证券和未决范围。',
 完成条件='来源可查、缺件及重名可区分、不会将过晚或未经核实的市场线索提升为资格。')
def inputs(db):
    pins={}
    for p,h in [(MANUAL,'a0b72ebb23535cd3a3df32acf41f1300e49b1181b5291333f94ea4ce8853d1be'),
      (ANCHOR,PINS[ANCHOR]),(TIME,'efd88b4e3bd883304bcb870aad0abe4b5a6e0540c0034a214a876e20ce906708'),
      (RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0'),(SCRIPT,sha(SCRIPT))]:
        pin(pins,p,h)
    for t,p,h in [('a0',ANCHOR.parent/'观察定位.parquet',read(ANCHOR)['files']['观察定位.parquet']),
                  ('clock0',TIME.parent/'交易时钟.parquet',read(TIME)['files']['交易时钟.parquet']),
                  ('master0',MASTER,'2690def0a70b0affd344cb4b38f5f5eba40f577b3bfee41253ffc0ae95fb63db'),
                  ('periods',FILES/'periods.parquet','acf1b071c37eaee33f4f73bee6ff2d527f0cc439b40eca0f925c56f67ca23262')]:
        db.read_parquet(pin(pins,p,h)).create_view(t)
    q=db.execute
    q("set timezone='UTC'")
    q("""create temp table panel0 as select a.id,a.d,a.monthly,a.asof_day,a.outside0,c.cutoff_utc::timestamptz cutoff,
        m.cik,m.cik_size,m.ticker,p.symbol_hint sym,p.valid_from lo,p.valid_to hi,p.exchange_hint exchange0,
        p.issue,p.transition,p.segment,p.symbol_gap,p.market_gap,false eligible
        from a0 a join clock0 c using(d,monthly,asof_day)
        left join master0 m on a.id::varchar=m.permaticker and m.price_role='stocks'
        left join periods p on p.security_id='SHARADAR:'||a.id and p.valid_from<=a.asof_day and p.valid_to>a.asof_day
        where a.d between '2015-01-01' and '2018-12-31'""")
    check(q("""select count(*),count(distinct(id,d,monthly)),countif(not outside0),countif(outside0),countif(cutoff is null)
         from panel0""").fetchone()==(2745933,2745933,2488664,257269,0),'原观察')
    return pins
def discover(q):
    issuers={int(c):bool(v) for c,v in q("""select cik,bool_or(not outside0) from panel0 where cik is not null group by 1""").fetchall()}
    short=[]
    for p in sorted(RAW.glob('*/*/*')):
        if p.suffix.lower() not in ('.txt','.htm','.html') or p.stem.endswith('-index'):continue
        acc=p.parent.name
        if not re.fullmatch(r'\d{10}1[3-8]\d{6}',acc) or not p.parent.parent.name.isdigit():continue
        c=int(p.parent.parent.name)
        short.append((p,c,acc[:10]+'-'+acc[10:12]+'-'+acc[12:],issuers.get(c)))
    return issuers,short
def register(db,pins):
    q=db.execute
    issuers,short=discover(q)
    local={(c,no) for _,c,no,_ in short}
    pin(pins,PACKAGE,read(RECEIPT)['digest'])
    entries=[];absent=[]
    with ZipFile(PACKAGE) as z:
        for c in sorted(set(issuers)|{c for c,_ in local}):
            try:data=json.loads(z.read(f'CIK{c:010d}.json'))
            except KeyError:
                absent.append(c);continue
            check(int(data['cik'])==c,'CIK')
            a=data['filings']
            for g in [a['recent']]+[json.loads(z.read(x['name'])) for x in a['files']
                    if x['filingTo']>='2013' and x['filingFrom']<'2019']:
                for j,no in enumerate(g['accessionNumber']):
                    form=g['form'][j];filed=g['filingDate'][j]
                    if not ('2013'<=filed<'2019' and form in ANNUAL and c in issuers) and (c,no) not in local:continue
                    stamp=g['acceptanceDateTime'][j]
                    if stamp:check(datetime.fromisoformat(stamp).utcoffset() is not None,'时区')
                    entries.append((str(c).zfill(10),no,form,filed,g['reportDate'][j],stamp,g['primaryDocument'][j],
                                    form in ANNUAL,issuers.get(c)))
    data=[]
    for p,c,no,scope in short:
        rel=str(p.relative_to(RAW));r=Path(str(p)+'.json')
        check(p.is_file() and not p.is_symlink() and p.resolve().is_relative_to(RAW.resolve()),'原件路径')
        pin(pins,r,sha(r));meta=read(r)
        check(meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and meta['bytes']==p.stat().st_size,'原件记录')
        data.append((str(c).zfill(10),no,rel,meta['sha256'],meta['bytes'],meta['at'],scope,p.name,p.suffix=='.txt' and p.stem==no))
    for t,cols,values in [('sub0','cik adsh form filed period0 accepted main0 annual inside0',entries),
         ('src0','cik adsh rel digest bytes0 fetched inside0 fname envelope',data)]:
        q('create temp table '+t+' as select '+','.join('unnest(?) '+x for x in cols.split()),[list(u) for u in zip(*values)])
    q("""create temp table docs as select s.*,u.* exclude(cik,adsh,inside0),case when u.adsh is null then 'NO_RECORD'
      when envelope then 'PACKAGE' when fname=main0 then 'PRIMARY' else 'ATTACHMENT' end role0,false eligible
      from src0 s left join sub0 u using(cik,adsh)""")
    q("""create temp table filings as select u.*,count(d.rel) local_files,
       countif(d.role0 in ('PACKAGE','PRIMARY')) primary_files,false eligible
       from sub0 u left join docs d using(cik,adsh) group by all""")
    check(q("select count(*),count(distinct rel) from docs").fetchone()==(len(data),)*2,'对应关系')
    check(q("select count(distinct(cik,adsh)) from filings").fetchone()[0]==len(entries),'唯一申报')
    return dict(absent=absent,files=[list(r) for r in q("""select inside0,count(*),count(distinct (cik,adsh)),count(distinct cik),
       sum(bytes0),countif(role0='ATTACHMENT'),countif(role0='NO_RECORD') from docs group by 1 order by 1""").fetchall()],
       panel=[list(r) for r in q("""select outside0,count(*),count(distinct id),count(distinct cik),
        countif(cik is null),countif(sym is null) from panel0 group by 1 order by 1""").fetchall()],
       annual=[list(r) for r in q("""select inside0,count(*),countif(primary_files>0),count(distinct cik),
        count(distinct cik) filter(primary_files>0) from filings where annual group by 1 order by 1""").fetchall()])
def finish(db,root,dest,tables,pins,stats,policy):
    root.mkdir(parents=True,exist_ok=True)
    with TemporaryDirectory(dir=root) as tmp:
        files=persist(db,Path(tmp),tables)
        for k,h in files.items():
            p=root/k
            if not p.exists():(Path(tmp)/k).rename(p)
            check(sha(p)==h,'回读')
    check(all(sha(Path(k))==h for k,h in pins.items()),'输入变化')
    print(dest,save_new(dest,dict(source=pins,stats=stats,policy=policy,version=RULE,plan=sha(PLAN),manual=sha(MANUAL),
           snapshot=V,files=files,eligible=False,applied=False)),stats,flush=True)
def run():
    guard(OUT,6<<30)
    with connect() as db:
        pins=inputs(db)
        stats=register(db,pins)
        finish(db,OUT,DOC,[('文件对照','docs','rel'),('年报和原件索引','filings','cik,adsh'),
            ('观察范围','panel0','id,d,monthly')],pins,stats,POLICY)
if __name__=='__main__':
    with external_output_lock(M/'早期上市资料.lock'):run()
