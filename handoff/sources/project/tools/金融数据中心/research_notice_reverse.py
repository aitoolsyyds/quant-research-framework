"""Reverse Item 4.02 audit. The SEC index is independent of the vendor notice list. No automatic substitution."""
import re,html
from research_notice_dates import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
    connect,VERSION,TemporaryDirectory,REPORT as DATES,DEST as D,IE,persist,POLICY as BASE,dt,zipfile,json,Counter)
from research_panel import MASTER
from research_gp_clock import inputs
from symbol_filings import RAW
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'申报反查通知'
REPORT=DEST/'未标记的期间风险.json'
POLICY=dict(BASE,目标='从SEC原始8-K系列4.02反查没有供应商同日通知的月末财报引用。保留无CIK、多证券及无实际交付时间的限制。',
 范围='历史模型五千余只股票，原始申报包内全部相关主档和历史分卷。只对有数值且必要报告早于未匹配通知的实际观察补正文。',
 判断规则='按候选申报人回查申报号。以纽约接收日和登记日较晚者作潜在范围，并按实际接收是否早于观察截止筛查。正文按指明的受影响报告期核对，登记同日的版本仍需单列核对。',
 输出='未映射SEC申报和全部关联候选，按证券、时点、实际报告原行与报告期间记录通知风险。原始公告数据不变。',
 核验依据='直接逐分卷枚举SEC原始索引并与分区比对，按主体、档号、文件哈希及具体披露核查。单纯CIK相同不能证明会计主体连续。',
 业务边界='仅确认报告期间相交。单字段实际差错、主体连续性、修订覆盖及更正额仍待核，非相交也不证明已消除风险。后见材料不回填。',
 独立验收='原始压缩包直接枚举4.02申报与独立索引双向核查。原件指明期间与实际输入逐键对齐，分开同表多股和共同文件。',
 完成条件='未覆盖、未标记、多档、期间重叠和同日修订均有定位，保留已知不完整事项，不修改历史候选。')
# Accession-specific checks are limited to the report periods actually cited by this frozen model.
SCOPE={
 '0001193125-20-052671':('0c6e111fb59660ca192c2f28f8fd20afe22770f9f130ea2f40937a7a49854f48','Gulfport Energy Corporation','three and nine months ended September 30, 2019','2019-09-30','DEPLETION_AND_IMPAIRMENT'),
 '0001558370-23-015948':('ef32cfc9978ec1df766fae4aa97e773f119e5b0c7de654effd22eceee8609b63','revenue recognition','The first three fiscal quarters of the fiscal year ended March 31, 2023','2022-03-31 2022-06-30 2022-09-30 2022-12-31','REVENUE_AND_ANNUAL_DEPENDENCY'),
 '0001655020-19-000187':('9d911056f30a8911f5e38f9e441acf785691a6bbea0eb162f6260f84e9051ea8','Extraction Oil and Gas','three and nine months ended September 30, 2019','2019-09-30','REVENUE_CONTRACT'),
 '0001193125-16-776612':('4b7e8b44fda5e6e3559546d0e0a1783414af06dc375cd40b5a2e1339f24735e9','Lonestar Resources US','statement of cash flows for the nine months ended September 30, 2016','2016-09-30','CASH_FLOW'),
 '0001661920-18-000028':('383329c70bc5b97eda9d670c11fbb7b22dc9184fc9da5c6d92547b8fe1045d33','Lonestar Resources US','December 31, 2016 and 2017 (and the quarterly periods within those years)','2017-09-30 2017-12-31 2018-03-31','DEPRECIATION'),
 '0001213900-21-059554':('82e70e531507537a4c22f4db0c418d65cf6f8b44165381cb07f83ddaafde88f1','Power & Digital Infrastructure Acquisition','quarterly periods ended March 31, 2021 and June 30, 2021','2021-03-31 2021-06-30','REDEEMABLE_EQUITY')}
def prepare(db):
    check(sha(DATES)=='d11531ba6a09db4d9fc462546a49d2c280a930236ea87d1f47d15d9402d1c360','日期复核')
    paths,facts,source=inputs()
    prior=read(DATES);refs={**source,**prior['source'],str(DATES):sha(DATES),
      str(MASTER):'2690def0a70b0affd344cb4b38f5f5eba40f577b3bfee41253ffc0ae95fb63db'}
    for name,h in prior['files'].items():refs[str(D/name)]=h
    check(all(sha(Path(k))==h for k,h in refs.items()),'历史输入')
    for v,p in [('trial',paths),('facts',facts),('m',str(MASTER)),('z',str(D/'通知关联.parquet')),
         ('e',[k for k in refs if k.endswith('/filings.parquet')])]:
        db.read_parquet(p,hive_partitioning=False).create_view(v)
    q=db.execute
    q("""create temp table universe as select m.security_id,m.cik,m.ticker,m.lo,m.hi,
           min(observation_date) d1,max(observation_date) d2 from m join trial using(security_id) group by all""")
    check(q('select count(*),count(distinct security_id),count(cik),count(distinct cik) from universe').fetchall()
           ==[(5097,5097,5093,4948)],'主档')
    q("""create temp table sec as select e.*,
          strftime(acceptanceDateTime::timestamptz at time zone 'America/New_York','%Y-%m-%d') ny
          from e semi join universe using(cik) where form in ('8-K','8-K/A')
            and list_contains(string_split(replace(items,' ',''),','),'4.02')""")
    q("""create temp table rev as select u.*,s.* exclude(cik),false eligible from universe u join sec s using(cik)
       anti join z on z.security_id=u.security_id and z.accession=s.accessionNumber""")
    q("""create temp table flags as with r as (
       select security_id,observation_date d,cutoff_utc cut,route,dim,notice_review,
       unnest(if(dim='ARY',annual_ordinals,quarter_ordinals)) idx from trial,unnest(required) t(dim) where numerical_state='FINITE')
       select r.*,v.ticker,v.cik,v.accessionNumber,v.primaryDocument,v.ny,v.filingDate,v.acceptanceDateTime,
          f.reportperiod,f.date filed, r.dim=r.route direct,false eligible
       from r join rev v using(security_id) join facts f on f.ordinal=r.idx and f.security_id=r.security_id
       where v.acceptanceDateTime::timestamptz<=r.cut::timestamptz and f.date<greatest(v.ny,v.filingDate)""")
    return refs
def audit(db):
    q=db.execute
    ciks=[c for c, in q("select distinct cik from universe where cik is not null").fetchall()]
    index=Counter(q("select cik,member,ordinal::int,accessionNumber,form,items,filingDate,acceptanceDateTime,primaryDocument from sec").fetchall())
    seen=Counter();parts=0
    with zipfile.ZipFile(read(IE/'规则.json')['source']['path']) as z:
        for cik in ciks:
            main='CIK'+cik+'.json';body=json.loads(z.read(main))
            check(str(body['cik']).zfill(10)==cik,'主体')
            a=body['filings']
            for name in [main]+[r['name'] for r in a['files']]:
                parts+=1
                v=a['recent'] if name==main else json.loads(z.read(name))
                for j,item in enumerate(v['items']):
                    if '4.02' in [s.strip() for s in item.split(',')] and v['form'][j] in ('8-K','8-K/A'):
                        seen[cik,name,j,v['accessionNumber'][j],v['form'][j],item,v['filingDate'][j],v['acceptanceDateTime'][j],v['primaryDocument'][j]]+=1
    check(index==seen,'SEC反向差异 '+str([sum((index-seen).values()),sum((seen-index).values())]))
    return [len(ciks),parts,sum(seen.values())]
def terms(db,refs):
    q=db.execute
    docs=q('select distinct cik,accessionNumber,primaryDocument from flags order by 1,2').fetchall()
    check(len(docs)==6 and {r[1] for r in docs}==set(SCOPE),'文档范围变化')
    terms=[]
    for cik,acc,doc in docs:
        h,issuer,phrase,periods,cause=SCOPE[acc]
        rel='/'.join((str(int(cik)),acc.replace('-',''),doc));p=RAW/rel
        m=p.with_suffix('.htm.json');r=read(m)
        check(sha(p)==r['sha256']==h and r['url']=='https://www.sec.gov/Archives/edgar/data/'+rel,'原件')
        refs[str(p)]=h;refs[str(m)]=sha(m)
        b=re.sub(r'(?si)<(script|style|ix:header)\b.*?</\1>',' ',p.read_text(errors='replace'))
        txt=' '.join(html.unescape(re.sub('<[^>]*>',' ',b)).split())
        check(issuer in txt and phrase in txt and '4.02' in txt and 'relied upon' in txt,'披露')
        terms.append((acc,periods,cause,r['url']))
    q("""create temp table terms as select unnest(?) accessionNumber,unnest(?) periods,unnest(?) cause,unnest(?) url""",
      [list(x) for x in zip(*terms)])
    q("""create temp table affected as select f.*,t.cause,t.url,list_contains(string_split(t.periods,' '),f.reportperiod) in_scope
        from flags f join terms t using(accessionNumber)""")
    check(q("""select count(*),count(distinct (security_id,d)),count(distinct idx),countif(notice_review),
          countif(not direct),countif(filed>=least(ny,filingDate)) from affected""").fetchall()==[(49,19,19,0,0,0)],'归因')
    return [list(r) for r in q("""select ticker,accessionNumber,count(distinct d),count(distinct d) filter(in_scope),
        count(distinct idx),count(distinct idx) filter(in_scope) from affected group by 1,2 order by 1,2""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=prepare(db);stats=terms(db,refs);evidence=audit(db)
        scope=list(db.execute("""select count(*),count(distinct security_id),count(distinct accessionNumber),
           countif(ny between d1 and d2) from rev""").fetchall()[0])
        db.execute("create temp table unresolved as select * from universe where cik is null")
        files=persist(db,Path(tmp),[('SEC反查','rev','security_id,accessionNumber,member,ordinal'),
          ('未标记引用','affected','security_id,d,accessionNumber,idx'),('缺主体','unresolved','security_id')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=refs,
          policy=POLICY,files=files,stats=stats,scope=scope,original=evidence,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'读回')
        print(REPORT,sha(REPORT),evidence,scope,stats)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
