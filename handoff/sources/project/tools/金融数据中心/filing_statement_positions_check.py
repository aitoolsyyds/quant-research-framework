"""Independently read official source rows, column order, period keys and surrounding statement disclosures."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
import re
from center import M,V,guard,check,external_output_lock,read,sha
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from symbol_documents import parse
from filing_flow_statement import Reader
from filing_sxtc import META
from filing_statement_prior import REPORT as PRIOR
from filing_statement_costs import REPORT as COSTS
from filing_statement_totals import REPORT as TOTALS
from filing_statement_positions import REPORT,TRACE,SCOPE,BEFORE,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'原报金额反向复查'/sha(SCRIPT)[:16]
PROOF=OUT/'逐笔复验.json'
POLICY=dict(BASE,独立验收='按固定报表行用事件解析法重新读取列。金额按千分位、括号及小数点独立解析。按当前列、非首列、脚注和跨年财政年分别核对。比对标准化原始全键及历史断点。使用同件管理层说明检验表头冲突，仅作反证。',
    判断规则='财报正文中美元原额或近似金额与表头冲突时单列证据。整千换算不作为修复依据。扣除重复主表与季度列对照，按 315 个原序号对账。')
# Direct evidence or rounded narrative observations. The radius is half a displayed unit.
CONTEXT={
 137:('Cost of revenue for the three months ended June 30, 2014 of $78,205',78205,0),
 138:('Gross loss for the three months ended June 30, 2014 was $31,161',-31161,0),
 139:('Revenue for the three months ended June 30, 2014 of $47,044',47044,0),
 192:('cost of sales associated with the first quarter 2013 was $4.4 million',4400000,50000),
 248:('three months ended September 30, 2011, we had $1,677 in revenue',1677,0),
 271:('Rental income for the three months ended March 31, 2015 was approximately $30,200',30200,50),
 303:('Cost of revenues decreased by $5,394,993, or 31.8%, to $11,557,563',11557563,0),
 304:('Our gross profit increased by $229,267, to $6,301,169',6301169,0),
 305:('Our revenues decreased by $5,165,726, or 22.4%, to $17,858,732',17858732,0),
 306:('Cost of revenues increased by approximately $3.4 million, or 79%, to approximately $7.8 million in fiscal year 2024',7800000,50000),
 307:('Gross profit increased by approximately $0.6 million, or 32%, to approximately $2.4 million in fiscal year 2024',2400000,50000),
 308:('Revenue increased by approximately $4.0 million, or 65%, to approximately $10.2 million in fiscal year 2024',10200000,50000)}
def amounts(text):
    for word in re.findall(r'(?<!\S)(?:\(\s*[\d,.]+\s*\)|-?[\d,.]+)(?!\S)',text):
        if not re.search(r'\d',word):continue
        s=word.replace(',','').strip('() ')
        yield (-1 if '(' in word else 1)*Decimal(s)
def check_cell(c,page,reader,v):
    n=c['ordinal'];line=reader.rows[c['row']];head=c['header']
    check(line==c['line'] and line in page,'单元格 '+str(n))
    # Count only the comparative columns, then account for any explicit note marker.
    p=1 if n in (89,122,123,124,166) else 2 if n in (85,86,115,148,149,150,169,170,247,313,314) else 0
    p+=n in (284,285,286,287,301,314)
    vals=list(amounts(line))
    check(p<len(vals) and vals[p]==Decimal(c['display']),'数值位置 '+str(n)+' '+line)
    if n==81:check('Fiscal year 2010 ended January 1, 2011' in page,'财年')
    else:check(v['key'][3][:4] in head,'期间')
    if n in (85,86,148,149,150):check(re.search(r'Six Months.*Three Months',head,re.I),'期间顺序')
    if n in (89,122,123,124,166):check('2010 2011' in head,'前期在首列')
    if n in (115,247):check('2009 2010 2011' in head,'年度列')
    if n in (313,314):check('HK$’000 HK$’000 HK$’000 US$’000' in head and v['currency']=='HKD','币种列')
    if n in (169,170):check('Chinese Yuan (Renminbi) U.S. Dollars' in head and v['key'][3][:4]+' '+v['key'][3][:4] in head and v['currency']=='CNY','币种')
    units=re.findall(r"(?i)million|thousand|[’']000|000[’']|ARS 000",head)
    scale=1 if not units else 1000000 if units[-1].lower()=='million' else 1000
    check(scale==c['scale'],'单位 '+str(n))
    shown=vals[p]*scale;cost=v['key'][4]=='cor' and shown<0
    effective=-shown if cost else shown
    vendor=Decimal(v['ar']);tag=Decimal(v['xml'])
    expected=('AR_DISPLAY_NEG_COST' if cost else 'AR') if vendor==effective else 'TAG' if tag==effective else 'OTHER'
    check(c['match']==expected and shown==Decimal(c['literal']) and effective==Decimal(c['expense_comparison']),'换算')
    proof=dict(row=c['row'],position=p+1,value=str(effective),comparison=expected,eligible=False)
    if n in CONTEXT:
        quote,target,radius=CONTEXT[n];i=page.casefold().find(quote.casefold())
        check(i>=0,'原文 '+str(n))
        hit=[name for name,x in [('AR',vendor),('TAG',tag)] if abs(x-target)<=radius]
        check(hit==(['TAG'] if n in (192,248,271) else ['AR']),'解释矛盾 '+str(n))
        proof.update(context=page[max(0,i-90):i+len(quote)+100],offset=i,value_center=target,radius=radius,agrees=hit[0])
    return proof
def run():
    guard(OUT,4<<30)
    check(sha(REPORT)=='52e8d09b157436cd1e0b3a4b388daf03d85eb47233d4707ba6e970d74672df6d','金额')
    x=read(REPORT);d=read(TRACE);tasks=read(SCOPE)['tasks']
    check(sha(BEFORE)==x['before'] and sha(TRACE)==x['source'] and sha(SCOPE)==x['scope'],'输入')
    check(all(sha(p)==read(BEFORE)['evidence'][str(p)] for p in [META,PRIOR,COSTS,TOTALS]),'旧件')
    old={v['ordinal'] for v in d['fields'] if v['control'] is not None}
    used={v['ordinal'] for r in read(PRIOR)['results'].values() for v in r['cases']}
    cost={v['ordinal'] for v in read(COSTS)['records'].values()}
    q4={v['ordinal'] for v in d['fields'] if v['key'][1]=='ARQ' and v['key'][4] in read(TOTALS)['cases'].get(v['acc'],{}).get('fields',{})}
    seen={};keys=Counter();by=Counter()
    for k,r in x['records'].items():
        ref=r['ref'];h,texts=parse(tasks[k],ref)
        check(all(h['checks'][a] for a in ('bytes','primary','cik','accession','form','filed')),'主件')
        seq='4' if r['name']=='usas_ex992.htm' else h['primary'][0]
        doc=h['docs'][seq];check(doc['name']==r['name'],'正文')
        b=Path(ref['path']).read_bytes().split(b'<DOCUMENT>')[doc['position']]
        reader=Reader();reader.feed(b.split(b'<TEXT>')[1].split(b'</TEXT>')[0].decode());reader.close()
        for c in r['cases']:
            n=c['ordinal'];v=d['fields'][n]
            check(str(n) not in seen and k==v['acc'] and c['key']==v['key'] and c['ar']==v['ar'] and c['xml']==v['xml'],'原序号')
            seen[str(n)]=check_cell(c,texts[seq],reader,v);by[c['source']]+=1
            keys[tuple(c['key'])+(str(c['ar']),)]+=1
    rest=set(map(int,seen));groups=[old,used,cost,q4,rest]
    check(len(d['fields'])==315 and [len(t) for t in groups]==[25,39,22,16,220] and
          len(used&q4)==7 and set.union(*groups)==set(range(315)) and len(keys)==220,'去重')
    with connect() as db:
        files=read(META)['files']
        check(all(sha(Path(p))==h for p,h in files.items()),'分区摘要')
        db.read_parquet(list(files),hive_partitioning=False).create_view('raw')
        db.execute('create temp table keys(ticker varchar,dimension varchar,date varchar,reportperiod varchar,item varchar)')
        db.executemany('insert into keys values (?,?,?,?,?)',[t[:5] for t in keys])
        rows=db.execute("""select k.*,case k.item when 'revenue' then r.revenue when 'gp' then r.gp when 'cor' then r.cor end
           from keys k join raw r using(ticker,dimension,date,reportperiod)""").fetchall()
        check(Counter(rows)==keys,'记录')
    result=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),source=sha(REPORT),meta=sha(META),items=seen,
       counts=dict(by),explanations=dict(Counter(i['agrees'] for i in seen.values() if 'agrees' in i)),
       covered=sorted(set.union(*groups)),overlap=sorted(used&q4),eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),by,result['explanations']);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
