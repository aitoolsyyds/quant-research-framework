"""Re-read candidate headers and cover cells independently. Evaluate at the original time only."""
from html.parser import HTMLParser
from collections import defaultdict,Counter
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
import re,hashlib,json
from early_sources import (PACKAGE,RAW,ZipFile,WORK,Path,M,V,connect,guard,external_output_lock,
    pin,sha,read,check,MANUAL,PLAN,RULE,finish,ANNUAL)
from early_material import load
from early_registration import (RESULT,REPORT,PROOF,DOC,SRC,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2早期市场依据'/sha(SCRIPT)[:16]
VALID=OUT/'受理定位独立复验.json'
OLD=RESULT.parent.parent/'40ad18ff635176d3'/RESULT.name
ORIGINAL=M.parent/'06_版本与恢复/程序存档/env-16462729519f39265f1412cb639dbf0e41fba4efd051bd8693f4e419acc84f56/tools/金融数据中心/early_registration.py'
POLICY=dict(BASE,目标='独立核实封面同一行的证券类别和场所，量化早期观察缺口。保留未核件，禁止把历史报告直接延伸到观察日。',
 输入='原始申报、全量年度登记、12月末日观察跨到次年1月的补充登记、证券区间及使用时钟。',
 判断规则='按当时已受理的年报及修订定位，未取得最新主件不选更早文件。必须同一行、同主体、单一市场、头部秒值匹配。无明确证券代码不能据当前主档授予正式资格。',
 输出='年度登记差异、逐件判定、观察与受理位置、主件缺口。角色仅为当时存在的受理线索。正式可见与历史连续性仍为未知。',
 独立验收='HTMLParser 与原文行解析对比。逐主体时钟排序和独立窗口查找，交叉对照截止、修订及原件。')
NY=ZoneInfo('America/New_York')
class Rows(HTMLParser):
    def __init__(self):
        super().__init__()
        self.lines=[];self.row=None;self.cell=None;self.prefix=[];self.skip=False
    def handle_starttag(self,k,attrs):
        if k in ('script','style'):self.skip=True
        if k=='tr':self.row=[]
        if k in ('td','th'):self.cell=[]
    def handle_data(self,d):
        if self.skip:return
        self.prefix.append(d)
        if self.cell is not None:self.cell.append(d)
    def handle_endtag(self,k):
        if k in ('script','style'):self.skip=False
        if k in ('td','th') and self.cell is not None:
            v=norm(' '.join(self.cell))
            if self.row is not None and v:self.row.append(v)
            self.cell=None
        if k=='tr' and self.row is not None:
            if len(self.row)==2:self.lines.append((self.row,norm(' '.join(self.prefix[-260:]))))
            self.row=None
def norm(v):
    return ' '.join(v.replace('\u200b','').replace('®','').replace('™','').replace('–','-').replace('’',"'").lower().split())
def independent(r,raw):
    if hashlib.sha256(raw).hexdigest()!=r['digest']:raise ValueError('摘要')
    main=raw
    if r['role0']=='PACKAGE':
        head,rest=raw.split(b'</SEC-HEADER>',1)
        pairs={}
        for line in head.decode('latin1').splitlines():
            k,_,v=line.partition(':')
            pairs.setdefault(k.strip(),[]).append(v.strip())
        check(pairs['ACCESSION NUMBER']==[r['adsh']] and r['cik'] in pairs['CENTRAL INDEX KEY']
            and pairs['FILED AS OF DATE']==[r['filed'].replace('-','')] and pairs['CONFORMED SUBMISSION TYPE']==[r['form']],'SGML')
        ny=head.split(b'<ACCEPTANCE-DATETIME>',1)[1][:14].decode()
        check(datetime.fromisoformat(r['accepted']).astimezone(NY).strftime('%Y%m%d%H%M%S')==ny,'秒值')
        label=b'<FILENAME>'+r['main0'].encode()+b'\n'
        main,=[p for p in rest.split(b'</DOCUMENT>') if label in p[:1800]]
    if b'<DOCUMENT>' in main[:90]:main=main.split(b'<TEXT>',1)[1]
    p=Rows();p.feed(main[:180000].decode(errors='replace'))
    for (title,market),context in p.lines:
        if title+' | '+market!=r['body0']:continue
        if not re.search(r'12\s*\(\s*b\s*\)',context):continue
        if not ('common stock' in title or 'ordinary share' in title or 'common share' in title):continue
        if any(x in title for x in ('preferred','warrant','depositary','unit','right','convertible')):continue
        if r['outcome']=='NASDAQ' and 'nasdaq' in market and not re.search('nyse|tase|london|toronto',market):return 'NASDAQ'
        if r['outcome']=='NYSE' and 'new york stock exchange' in market:return 'NYSE'
    return 'PARSE_REVIEW'
CURRENT='a46c5c036515278e104b8d3e0a804677e8fe41ba70f5c06561843ea7d136486e'
def setup(db):
    pins={str(SCRIPT):sha(SCRIPT)}
    db.execute("set timezone='UTC'")
    load(db,pins,DOC,SRC,[('文件对照','docs'),('年报和原件索引','filings'),('观察范围','panel')])
    load(db,pins,REPORT,PROOF,[('原件回读','vv')],False)
    load(db,pins,RESULT,CURRENT,[('登记行','lines0'),('单件结论','s0')])
    load(db,pins,OLD,'d43ed43684c4de5f7578b1058e4bd9af19a58c2f895241d73dd376bfacf26d30',[('单件结论','old0')],False)
    pin(pins,ORIGINAL,next(h for p,h in read(OLD)['source'].items() if p.endswith('/early_registration.py')))
    check(db.execute("""select coalesce(a.adsh,b.adsh),a.outcome,b.outcome from old0 a full join s0 b using(cik,adsh)
          where a.outcome is distinct from b.outcome""").fetchall()==[('0000711665-15-000017','NASDAQ','OTHER_REVIEW')],'新旧分类')
    return pins
def covers(q):
    cur=q("""select d.*,s.outcome,l.body0 from s0 s join docs d on d.rel=s.rel join lines0 l on l.rel=s.rel
       where s.outcome in ('NASDAQ','NYSE') and s.hits>0 and s.n0=1 order by d.rel""")
    cols=[r[0] for r in cur.description]
    marks=[]
    for i,values in enumerate(cur.fetchall(),1):
        r=dict(zip(cols,values))
        claim=independent(r,(RAW/r['rel']).read_bytes())
        marks.append((r['cik'],r['adsh'],r['rel'],r['outcome'],claim,False))
        if i%100==0:print('复验',i,flush=True)
    check(len(marks)==411,'复验候选')
    q('create temp table proof0 as select '+','.join('unnest(?) '+x for x in 'cik adsh rel proposed confirmed eligible'.split()),
        [list(a) for a in zip(*marks)])
def receipts(q):
    # The last daily observations for 2018 use the next session in January 2019.
    ids={c for c, in q('select distinct cik from panel where cik is not null').fetchall()}
    events=[]
    with ZipFile(PACKAGE) as z:
        for c in sorted(ids):
            v=json.loads(z.read('CIK'+c+'.json'))['filings']
            for g in [v['recent']]+[json.loads(z.read(o['name'])) for o in v['files'] if o['filingTo']>='2013' and o['filingFrom']<'2020']:
                for i,f in enumerate(g['form']):
                    if f not in ANNUAL:continue
                    day=g['filingDate'][i]
                    if '2013'<=day<'2020':
                        events.append((c,g['accessionNumber'][i],f,day,g['acceptanceDateTime'][i]))
    q('create temp table yearly as select '+','.join('unnest(?) '+x for x in 'cik adsh form filed accepted'.split()),
        [list(a) for a in zip(*events)])
    from publication_replay import compare
    compare(q,"select * from yearly where filed<'2019'","select cik,adsh,form,filed,accepted from filings where annual and inside0 is not null")
    check(q("""select count(*),count(distinct(cik,adsh)),count(accepted::timestamptz) from yearly""").fetchone()==(len(events),)*3,'时钟')
    q("""create temp table events0 as select y.*,y.accepted::timestamptz received,
        count(*) over(partition by y.cik,y.accepted::timestamptz) simultaneous,
        s.outcome,s.hits,s.rel,p.confirmed from yearly y left join s0 s using(cik,adsh)
        left join proof0 p using(cik,adsh) where y.accepted::timestamptz<=(select max(cutoff) from panel)""")
def trace(q):
    q("""create temp table traces as select a.id,a.d,a.monthly,a.asof_day,a.cutoff,a.outside0,a.cik,a.sym,
         a.cik_size,a.lo,a.hi,a.transition,a.exchange0,t.adsh,t.received,t.filed,t.form,t.outcome,t.confirmed,
         case when a.cik is null then 'NO_CIK' when t.adsh is null then 'NO_ANNUAL'
         when t.simultaneous>1 then 'SAME_SECOND' when t.filed>a.asof_day then 'LATER_FILED'
         when t.rel is null then 'NO_PRIMARY' when t.hits<1 then 'NO_HEADER'
         when t.confirmed is null then 'INCONCLUSIVE' when t.confirmed='PARSE_REVIEW' then t.confirmed
         when a.cik_size is distinct from 1 then 'SHARED_ISSUER'
         when t.filed<a.lo or t.received<timezone('America/New_York',a.lo::timestamp) then 'EARLIER_SEGMENT'
         when a.transition<>'' or a.sym='' then 'SYMBOL_REVIEW'
         when a.exchange0<>'' and t.confirmed<>a.exchange0 then 'MARKET_REVIEW'
         else 'ISSUER_ROW_ONLY' end reason,false eligible
         from panel a asof left join (select * from events0 qualify row_number()
         over(partition by cik,received order by adsh)=1) t on a.cik=t.cik and a.cutoff>=t.received""")
    q("""create temp table intervals as select cik,received,min(adsh) adsh,lead(received) over(partition by cik order by received) until0
         from events0 group by 1,2""")
    check(not q("""select 1 from traces a left join intervals i using(cik,adsh)
      left join (select cik,min(received) first_at from intervals group by 1) m on m.cik=a.cik
      where a.eligible or a.received>a.cutoff or (a.adsh is null and a.cutoff>=m.first_at)
        or (a.adsh is not null and (i.received is distinct from a.received or i.until0<=a.cutoff)) limit 1""").fetchone(),'向后定位')
    check(q("""select count(*),count(distinct (id,d,monthly)),countif(eligible),countif(asof_day>='2019')
          from traces""").fetchone()==(2745933,2745933,0,2657),'观察范围')
def summarize(q):
    return {k:[list(x) for x in q(sql).fetchall()] for k,sql in [
      ('covers','select proposed,confirmed,count(*),count(distinct cik) from proof0 group by 1,2 order by 1,2'),
      ('bridge',"select count(*),count(distinct cik) from events0 where filed>='2019'"),
      ('reasons',"""select reason,countif(not outside0),countif(outside0),countif(not outside0 and monthly)
         from traces group by 1 order by 1"""),
      ('uses',"""select outside0,confirmed,count(*),countif(monthly),count(distinct id),count(distinct cik),count(distinct adsh)
         from traces where reason='ISSUER_ROW_ONLY' group by 1,2 order by 1,2""")]}
def run():
    guard(OUT,6<<30)
    with connect() as db:
        pins=setup(db)
        q=db.execute
        covers(q);receipts(q);trace(q)
        q("create temp table hits0 as select * from traces where outcome is not null")
        finish(db,OUT,VALID,[('双解析','proof0','cik,adsh'),('受理序列','events0','cik,received,adsh'),
             ('本地观察','hits0','id,d,monthly')],pins,summarize(q),POLICY)
if __name__=='__main__':
    with external_output_lock(M/'早期上市资料.lock'):run()
