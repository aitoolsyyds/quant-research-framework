"""Separate first-filed periods, subsequent comparative statements and component totals in five mismatches."""
import re,hashlib
from collections import Counter
from datetime import date,timedelta
from pathlib import Path
from xml.etree import ElementTree as ET
from center import M,V,guard,check,external_output_lock,read,sha
from governance import PLAN,WORK,RULE
from filing_split_sources import BIND,RAW,path,accepted
from filing_split_primary import REPORT as P,SCOPE,POLICY as BASE
from filing_shift_facts import extract
from filing_directory_match import compare
from symbol_documents import parse
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'单季与累计金额定位'/sha(SCRIPT)[:16]
REPORT=OUT/'金额.json'
POLICY=dict(BASE,目标='区分季度原值、年度列示的季度比较值、年内累计及业务分项。追查五项差异直接证据。',
 判断规则='以申报号和主体、申报接收、起止日、单位及披露精度对齐。分部只在列明成员时读取，不能充当合并值。数值比较和会计原因分开。',
 业务边界='早季披露不得被年末比较列回填。保持隔离，未核实到达时点、会计连续性、衍生影响与修订前不切换数据库。',
 独立验收='按独立 SGML 解析及原表文本、年报分季表、原包和供应商版本对照复算。四季加总独立检验。')
def day_after(day):return (date.fromisoformat(day)+timedelta(days=1)).isoformat()
def decode(row,ref,files):
    k=row['accessionNumber'];p=path(row);main=p.with_name(row['primaryDocument']);page=p.with_name(k+'-index.htm')
    for f in (main,page):
        check(files[str(f)]==dict(digest=sha(f),meta=sha(f.with_suffix('.htm.json'))),'主件')
    check(ref==accepted(row),'原件')
    h,docs=parse(row,ref)
    check(h['issuers']==[row['cik']] and all(v for n,v in h['checks'].items() if n!='documents'),'申报头')
    d=compare(k,page,h)
    check(d['state'] in ('HEADER_EQUALS_CONTAINER','HEADER_EQUALS_DIRECTORY') and d['header_agrees'] and d['json_clock_agrees'],'目录')
    seq,x=extract(p.read_bytes(),h)
    check(seq in d['listed'] and h['primary']==['1'],'原始申报')
    root=ET.fromstring(x)
    periods={}
    for e in root.findall('{*}context'):
        ident=e.find('{*}entity/{*}identifier')
        if ident.text.strip()!=row['cik'] or not ident.get('scheme').endswith('/CIK'):continue
        if e.find('.//{*}scenario') is not None:continue
        segment=e.find('.//{*}segment');members=[]
        if segment is not None:
            if len(segment)!=1 or not segment[0].tag.endswith('}explicitMember'):continue
            members=[segment[0].text.strip()]
        check(e.get('id') not in periods,'重复语境')
        periods[e.get('id')]=[e.findtext('{*}period/{*}'+n,'').strip() for n in ('startDate','endDate')]+members
    usd={e.get('id') for e in root.findall('{*}unit') if len(e)==1 and e.findtext('{*}measure','').strip()=='iso4217:USD'}
    def number(tag,start,end,member=None):
        want=[start,end]+([member] if member else [])
        hits=[dict(context=e.get('contextRef'),ordinal=i,amount=int(e.text.strip()),precision=e.get('decimals'),name=e.tag)
           for i,e in enumerate(root) if e.tag.endswith('}'+tag) and '/us-gaap/' in e.tag and e.get('unitRef') in usd
           and periods.get(e.get('contextRef'))==want and e.text and e.text.strip()]
        check(len({t['amount'] for t in hits})==1 and all(t['precision']=='-3' for t in hits),k+' '+tag+' '+str(want)+' '+str(hits)[:220])
        return dict(accession=k,period=want,unit='USD',tag=tag,amount=hits[0]['amount'],locations=hits)
    item=dict(directory=d,xml=hashlib.sha256(x).hexdigest(),instance=seq,primary=sha(main),accepted=row['acceptanceDateTime'],
              available_from_vendor=None,eligible=False)
    return number,item
def run():
    guard(OUT,4<<30)
    cfg=read(BIND);src=read(RAW);primary=read(P)
    check(sha(P)=='9408e2e1513260ab61b2fe56de11efa6e2b959bcd4291bd9b51527a34d6ba03d' and primary['source']==sha(SCOPE) and
      read(SCOPE)['source']==sha(RAW) and src['source']==sha(BIND),'证据')
    info={};facts={}
    for k,row in cfg['tasks'].items():
        facts[k],info[k]=decode(row,src['files'][k],primary['files'])
    out=[]
    for v in cfg['cases']:
        code=v['code'];field=v['item'];ids=cfg['keys'][code];q=[facts[k] for k in ids]
        a,=[t for t in cfg['amounts'] if t['code']==code and t['field']==field]
        dates=[cfg['tasks'][k]['reportDate'] for k in ids]
        start=v['components']['annual']['start'];starts=[start]+[day_after(e) for e in dates[:-1]]
        tag=v['components']['direct']['tag']
        original=[f(tag,b,e) for f,b,e in zip(q,starts,dates,strict=True)]
        later=[q[3](tag,b,e) for b,e in zip(starts,dates,strict=True)]
        cumulative=[f(tag,start,e) for f,e in zip(q,dates,strict=True)]
        orig,after,ytd=([v['amount'] for v in records] for records in (original,later,cumulative))
        check(orig[3]==after[3]==v['restated']==ytd[3]-ytd[2] and sum(after)==ytd[3] and
          ytd[2]==sum(after[:3]) and ytd[2]==int(v['components']['interim']['amount']),'单季累计')
        ar,mr=([int(r[-1]) for r in a['records'][key]] for key in ('ARQ','MRQ'))
        ay,my=(int(a['records'][key][0][-1]) for key in ('ARY','MRY'))
        check(ar[3]==v['original']==ay-sum(ar[:3]),'原包')
        components=[]
        if code in ('LAUR','COHR'):
            check(orig[:3]==ar[:3] and after==mr and ay==my==ytd[3] and sum(orig[:3])-ytd[2]==after[3]-ar[3],'列报变化')
            reason='DISCONTINUED_OPERATION_REVIEW'
            if code=='COHR' and field=='revenue':
                components=[q[1]('DisposalGroupIncludingDiscontinuedOperationRevenue',b,dates[1],'iivi:TelluriumProductLineMember')
                    for b in (starts[0],starts[1])]
                check(components[0]['amount']-components[1]['amount']==orig[0]-after[0]==1152000,'产品线')
        else:
            check(orig==after,'原表总收入')
            if code=='REGI':
                components=[q[j]('SalesRevenueServicesGross',starts[j],dates[j]) for j in range(3)]
                components.append(q[3]('SalesRevenueServicesGross',start,dates[3]))
                part=[q[j]('OilAndGasRevenue',starts[j],dates[j]) for j in range(3)]+[q[3]('OilAndGasRevenue',start,dates[3])]
                check([r['amount'] for r in part]==ar[:3]+[ay] and my==ytd[3] and sum(mr)-my==-104000,'分项核对')
                reason='SERVICE_REVENUE'
            else:
                check(code=='AXAS','范围')
                components=[q[j]('OtherSalesRevenueNet' if not j else 'OtherIncome',starts[j],dates[j]) for j in range(3)]
                components.append(q[3]('OtherIncome',start,dates[3]))
                part=[q[0]('OilAndGasSalesRevenue',start,dates[0])]+[
                  q[j]('RevenueFromContractWithCustomerIncludingAssessedTax',starts[j],dates[j],'us-gaap:OilAndGasMember') for j in (1,2)]
                part.append(q[3]('ResultsOfOperationsRevenueFromOilAndGasProducingActivities',start,dates[3]))
                check([r['amount'] for r in part[:3]]==ar[:3] and my==ay==ytd[3] and mr==after,'油气核对')
                reason='OTHER_INCOME'
            check([x['amount']+y['amount'] for x,y in zip(components,part,strict=True)]==orig[:3]+[ytd[3]],'分项加总')
            components+=part
        out.append(dict(code=code,field=field,annual_comparative=later,original_report=original,cumulative=cumulative,related=components,
          reason=reason,ar=ar,mr=mr,ay=ay,my=my,uses=v['uses'],q4_gap=after[3]-ar[3],mr_quarter_sum_less_year=sum(mr)-my,eligible=False))
    summary=dict(program=sha(SCRIPT),policy=POLICY,snapshot=V,plan=sha(PLAN),version=RULE,source=sha(P),scope=sha(BIND),
       filings=info,results=out,corrected=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,summary),[(r['code'],r['field'],r['q4_gap']) for r in out])
    check(read(REPORT)==summary,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
