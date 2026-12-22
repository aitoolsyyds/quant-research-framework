"""Confirm the 2020 annual AYLA sign control and reconcile CYRX reporting precision."""
import re
from decimal import Decimal,ROUND_HALF_UP
from pathlib import Path
from xml.etree import ElementTree as ET
from center import M,V,guard,read,sha,external_output_lock,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_cost_signs import PROOF as SIGN
from filing_revision_amounts import OUT as CROSS,POLICY as BASE
from filing_revision_sources import SCOPE,path,accepted
from filing_directory_match import compare
from filing_shift_facts import extract
from symbol_documents import parse
from review_amounts import clean
from filing_revision_replay import SOURCE
SCRIPT=Path(__file__)
OUT=WORK/'成本反向与取整精度'/sha(SCRIPT)[:16]
PROOF=OUT/'主件核查.json'
REPORT=CROSS/'累计-421.json'
POLICY=dict(BASE,目标='以原表的单位、括号、年份与列来源区分金额符号及金额精度。',
 范围='AYLA 2020 年度毛利及 CYRX 2020 第四季度收入，含相关月度历史引用。',
 判断规则='按主表、年度季度分项、期间附注和原始标签四路对照。在共同精度复算，保留独立列示的原始精度。不将成本的括号直接写成负成本，不将取整差认成错误。',
 独立验收='AYLA 另取主件和目录与原件逐字节核对并由收入成本推导毛利。CYRX 由年报四季合计复验，并按前三季披露与全年独立倒推。禁止推断供应商的实际计算流程。')
def statement(k):
    row=read(SCOPE)['tasks'][k]
    ref=accepted(row);h,text=parse(row,ref)
    check(row['cik']=='0001124524' and all(h['checks'].values()) and ref==read(SOURCE/(k+'.json'))['ref'],'申报')
    return ref,text[h['primary'][0]]
def thousand(v):
    return int(Decimal(v).quantize(Decimal('1E3'),rounding=ROUND_HALF_UP))
def cyrx():
    cross=read(REPORT)
    a,=[r for r in cross['fields'] if r['classification']=='REVIEW']
    check(a['code']=='CYRX' and a['ordinal']==2570068 and len(a['uses'])==6 and a['item']=='revenue','差异')
    components=a['components']
    y=components['annual']['accession'];q=components['interim']['accession']
    annual,k=statement(y);interim,doc=statement(q)
    check(y==components['direct']['accession']=='0001104659-21-030112' and q=='0001104659-20-122587','申报号')
    segment='Nine Months Ended September 30, (000’s omitted) 2020 2019 2020 2019 Global Logistics Solutions:'
    places=[
      doc.index('Statements of Operations (unaudited) Three Months Ended Nine Months Ended September 30, September 30, 2020 2019 2020 2019 Revenues $ 11,172,084 $ 9,583,334 $ 30,335,165 $ 24,699,834'),
      doc.index(segment),doc.index('Total revenues $ 11,172 $ 9,583 $ 30,335 $ 24,700',doc.index(segment)),
      k.index('Statements of Operations (in thousands, except share and per share data) Years Ended December 31, 2020 2019 Service revenues $ 55,299 $ 33,942 Product revenues 23,397 — Total revenues 78,696 33,942'),
      k.index('quarterly financial data is as follows (in thousands): Quarter Ended March 31 June 30 September 30 December 31 Year ended December 31, 2020 Total revenues $ 9,774 $ 9,389 $ 11,172 $ 48,361')]
    check(0<places[2]-places[1]<600,'附注表')
    m,=cross['review']
    check(m['category']=='ROUNDING_OVERLAP' and m['accession']==q and
        sorted((int(v['value']),v['decimals']) for v in m['details']['candidates'])==[(30335000,'-3')]*2+[(30335165,'0')]*2,'披露精度')
    quarters=[9774000,9389000,11172000,48361000]
    fy=78696000;prior=30335165;rounded=30335000
    check(55299000+23397000==sum(quarters)==fy==int(components['annual']['amount']) and
       sum(quarters[:3])==rounded==thousand(prior) and fy-prior==a['original']==48360835 and
       fy-rounded==quarters[-1]==a['restated']==int(components['direct']['amount'])==thousand(a['original']),'两路推导')
    return dict(annual=annual,interim=interim,locations=places,months=a['uses'],quarters=quarters,year=fy,
      interim_full=prior,interim_rounded=rounded,difference=165,classification='COMPATIBLE_AT_DISCLOSED_PRECISION',
      limitation='取整相容，全年及季度表按千美元列示。不能证明第四季个位美元金额，不以差额更正。')
def ayla():
    data=read(SIGN);k='0001193125-21-092589';row=data['candidates'][k]
    f=path(row);p=f.with_name(row['primaryDocument']);idx=f.with_name(k+'-index.htm')
    ref=accepted(row);h,_=parse(row,ref)
    check(sha(f)=='526709faf9aa5238707cbb9c70e356f57eafb2716595153220feba4d83392c97' and all(h['checks'].values())
       and sha(p)==read(p.with_suffix('.htm.json'))['sha256']=='91c3c9571089c678b10236e1fb6dc553c60dcaae3fcdbdc1f720fce6ef62aba8' and
       sha(idx)==read(idx.with_suffix('.htm.json'))['sha256']=='ed4284f362622617d1fdd93b5bd42baa6045119962c39db06e00c4dee484f681','来源')
    d=compare(k,idx,h)
    check(d['state']=='HEADER_EQUALS_CONTAINER' and not d['issues'] and not d['missing_renders'] and not d['unmatched_inputs']
          and d['header_agrees'] and d['json_clock_agrees'],'目录')
    def entry(raw):return raw.split(b'<DOCUMENT>')[1].partition(b'</DOCUMENT>')[0].strip()
    body,n=re.subn(rb'<script\b[^>]*></script>',b'',entry(p.read_bytes()),flags=re.I)
    check(n==1 and body==entry(f.read_bytes()),'主件')
    s=clean(body.decode('utf8'))
    at=s.index('CONSOLIDATED STATEMENTS OF OPERATIONS U.S. dollars in thousands (except shares and per shares data) Year ended December 31, 2019 Year ended December 31, 2020 Revenue from License Agreement $ 2,334 $ 3,708 Cost of Revenue (1,285 ) (3,708 ) Gross Profit 1,049 — Research and Development $ 14,424 $ 22,406 General and Administrative 4,336 7,371 Operating Loss (17,711 ) (29,777')
    root=ET.fromstring(extract(f.read_bytes(),h)[1])
    c,=[el.get('id') for el in root.findall('{*}context') if el.findtext('{*}entity/{*}identifier')=='0001797336'
      and el.findtext('{*}period/{*}startDate')=='2020-01-01' and el.findtext('{*}period/{*}endDate')=='2020-12-31'
      and el.find('.//{*}segment') is None and el.find('.//{*}scenario') is None]
    actual={}
    for tag in ('Revenues','CostOfRevenue','GrossProfit','OperatingIncomeLoss'):
        t,=[e for e in root if '/us-gaap/' in e.tag and e.tag.endswith('}'+tag) and e.get('contextRef')==c]
        u,=[v for v in root.findall('{*}unit') if v.get('id')==t.get('unitRef')]
        check(len(u)==1 and u[0].text.strip()=='iso4217:USD' and t.get('decimals')=='-3','千美元')
        actual[tag]=int(t.text)
    check(actual==dict(Revenues=3708000,CostOfRevenue=3708000,GrossProfit=0,OperatingIncomeLoss=-29777000)
        and 3708000-3708000-22406000-7371000==actual['OperatingIncomeLoss'],'主表')
    hit,=[v for v in data['hits'] if v['key'][:4]==['AYLA','ARY','2021-03-24','2020-12-31']]
    check(hit['same_end']==[k] and hit['key'][6:]==['3708000','-3708000','3708000','3708000','0','7416000']
         and [u[1] for u in hit['references']]==['2021-05-28','2021-06-30'],'试算引用')
    return dict(ref=ref,directory=d,context=c,primary=sha(p),offset=at,amounts=actual,uses=hit['references'],
        classification='RETAIN_ORIGINAL',limitation='原申报年度毛利为零。未确认重述版本来源、跨期和供应商可用时间，不据此改写。')
def run():
    guard(OUT,4<<30)
    check(sha(REPORT)=='5d752af7adcd3fe17a6fa3ef998c65ec76ccfc57ade19125117b9313798d4d59'
        and sha(SIGN)=='5cc981496b5d7cb8aa8cb95730838e64499626f40b24430d2838686832d1ddcb','版本')
    result=dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,source=sha(REPORT),
        signs=sha(SIGN),ayla=ayla(),cyrx=cyrx(),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result))
    check(read(PROOF)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
