"""Resolve the actual display contexts behind selected SEC matches. Never transfer amounts into a production view."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
from xml.etree import ElementTree as ET
import re
from center import guard,M,V,check,sha,read,external_output_lock
from evidence import save_new
from governance import PLAN,WORK,RULE
from merger_period_replay import PROOF
from merger_case_indexes import indexes
from merger_case_sources import REPORT as FILES,SCOPE,path,PRIOR,R,POLICY as BASE
from merger_filings_review import clean
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'合并财报原件差异复核'/sha(SCRIPT)[:16]
REPORT=OUT/'逐件核对.json'
POLICY=dict(BASE,目标='追踪三种差异的真实申报上下文，核对正文合计、分项、XML语境、期末和报告单位。',
 输入='34份完整申报、8份目录、20条重述键与各自来源、Companyfacts原包定位、四季与年度独立对账。',
 判断规则='官方申报存在表头数差异保留缺口。原文、附注与结构化附件按原申报号视为同源，金额、单位和日期同时核查，不能把被投资主体和报表主体合并。',
 输出='原文头与附件清单、全部无分部的资产和毛利实例、逐项语境与归属疑点。暂不更正原数。',
 独立验收='重查原始SGML、索引逐序号文件、同件XML及正文差异，用比较期与合并前身做反例。')
def tags(row):
    out=[]
    for block in path(row).read_bytes().split(b'<DOCUMENT>')[1:]:
        h,raw=block.split(b'<TEXT>',1)
        if not (b'<TYPE>EX-101.INS' in h or re.search(rb'(?im)^<FILENAME>.*_htm\.xml',h)):continue
        seq=re.search(rb'(?m)^<SEQUENCE>(\d+)',h)[1].decode()
        raw=raw.split(b'</TEXT>',1)[0].strip()
        if raw.startswith(b'<XML>'):raw=raw[5:raw.rindex(b'</XML>')].strip()
        if raw.startswith(b'<XBRL>'):raw=raw[6:raw.rindex(b'</XBRL>')].strip()
        root=ET.fromstring(raw)
        for element in root.iter():
            if element.text:element.text=element.text.strip()
        names={e.get('id'):e for e in root.findall('{*}context')}
        units={e.get('id'):e for e in root.findall('{*}unit')}
        for i,v in enumerate(root):
            tag=v.tag.split('}')[-1]
            if tag not in ('Assets','GrossProfit') or v.text is None or 'contextRef' not in v.attrib:continue
            ns=v.tag.split('}')[0][1:]
            if not ('us-gaap/' in ns or 'ifrs-full' in ns):continue
            context=names[v.get('contextRef')]
            if context.find('.//{*}segment') is not None or context.find('.//{*}scenario') is not None:continue
            unit=units[v.get('unitRef')]
            check(len(unit)==1 and unit.findtext('{*}measure').startswith('iso4217:'),'单位')
            issuer=context.findtext('.//{*}identifier')
            check(int(issuer)==int(row['cik']),'申报人')
            out.append(dict(tag=tag,seq=seq,ordinal=i,ns=ns,context=v.get('contextRef'),issuer=issuer,unit=unit.findtext('{*}measure').split(':')[-1],
                start=context.findtext('.//{*}startDate'),end=context.findtext('.//{*}instant') or context.findtext('.//{*}endDate'),
                amount=str(Decimal(v.text)),decimals=v.get('decimals')))
    return out
def directory(f,h):
    p=f.with_name(f.stem+'-index.htm')
    ref=read(p.with_suffix('.htm.json'))
    check(sha(p)==ref['sha256'] and ref['url']==read(f.with_suffix('.txt.json'))['url'].rsplit('/',1)[0]+'/'+p.name,'来源')
    raw=p.read_bytes()
    head=int(re.search(rb'PUBLIC DOCUMENT COUNT:\s*(\d+)',f.read_bytes())[1])
    doc=clean(raw)
    check('Documents '+str(head)+' ' in doc and f.name+' '+str(f.stat().st_size) in doc,'申报大小')
    listed={}
    for tr in re.findall(rb'(?is)<tr\b.*?</tr>',raw):
        cells=[clean(b) for b in re.findall(rb'(?is)<td\b.*?</td>',tr)]
        if not cells or not cells[0].isdigit():continue
        seq=cells[0]
        check(len(cells)==5 and seq not in listed and h['docs'][seq]['name']==cells[2].split()[0] and h['docs'][seq]['kind']==cells[3],'目录差异')
        listed[seq]=cells[2].split()[0]
    others={s:x['name'] for s,x in h['docs'].items() if s not in listed}
    check('1' in listed and all(re.fullmatch(r'R[1-9][0-9]*\.htm',v) or v in
          {'Show.js','report.css','FilingSummary.xml','MetaLinks.json','Financial_Report.xls','Financial_Report.xlsx',f.stem+'-xbrl.zip'} for v in others.values()),'目录与展示文件')
    return dict(path=str(p),digest=sha(p),reported=head,actual=len(h['docs']),listed=listed,other=others,status='COUNT_UNRESOLVED')


# Each text anchor is scoped to one document, inclusive of the original column or context.
ASSET={
 '0001615774-19-008188':('B. RILEY PRINCIPAL MERGER CORP. Condensed Balance Sheets March 31, December 31, 2019 2018','Total current assets 31,665 49,658 Deferred offering costs 372,422 162,500 Total assets $ 404,087',404087,'AMOUNT_SCALE_CONFLICT'),
 '0001104659-20-128076':('HEDOSOPHIA HOLDINGS CORP. V CONDENSED BALANCE SHEET SEPTEMBER 30, 2020','Current assets - cash $ 144,584 Deferred offering costs 321,595 TOTAL ASSETS $ 466,179',466179,'AMOUNT_SCALE_CONFLICT'),
 '0001558370-24-012269':('ANGEL STUDIOS, INC. CONDENSED CONSOLIDATED BALANCE SHEETS (Unaudited) As of June 30, 2024','Total assets $ 73,765,284 $ 98,258,195',73765284,'ISSUER_CONFLICT'),
 '0001477932-22-006237':('AMERICAN ACQUISITION OPPORTUNITY INC. Balance Sheet June 30, 2022','Total Current Assets 305,568 1,070,687 Cash Held in Trust account 15,811,165 106,116,023 Cash Held in Escrow account 280,875 - TOTAL ASSETS $ 116,397,608',116397608,'COMPONENT_SUM_CONFLICT'),
 '0001104659-20-059529':('GRAF INDUSTRIAL CORP. CONDENSED BALANCE SHEETS March 31, 2020','Total current assets 659,544 727,789 Investments held in Trust Account 249,560,868 248,988,147 Total Assets $ 250,220,412',250220412,'DISPLAY_AND_XML_CONFLICT')}
OTHER={
 '0001628280-23-028862':('As of June 30, 2022 As Previously Reported Impact of Revision As Revised Balance Sheets: Total assets $ 309,603,293','REVISION_TABLE'),
 '0001013762-24-002177':('Total assets at December 31, 2023 and September 30, 2023 December 31, 2023 September 30, 2023 Financial services $ 1,938,512 $ 1,004,708 Corporate/Other 443,062 2,347,917 Total $ 2,381,574 $ 3,352,625','DISPLAY_PERIOD_CONFLICT'),
 '0001493152-19-017898':('Summary financial information on NCL as of September 30, 2018 is: Total assets $ 46,647,571','OTHER_ENTITY'),
 '0001628280-21-010327':('Segment assets 36,068 2,515 38,583 ( 3,085 ) 35,498','SEGMENT_TOTAL'),
 '0001628280-21-017019':('Segment assets 50,231 2,672 52,903 ( 2,687 ) 50,216','SEGMENT_TOTAL'),
 '0001558370-22-017832':('Total assets 497,219 85,275 n/a 582,494','SEGMENT_TOTAL')}
def match(f,rows):
    v=f['raw']
    matches=[j for j,x in enumerate(rows) if x['tag']==f['tag'] and x['unit']==f['unit'] and f['ns'] in x['ns']
             and x['end']==v['end'] and x['start']==v.get('start') and Decimal(x['amount'])==Decimal(v['val'])]
    check(matches,'原始标签 '+v['accn'])
    return matches
def run():
    guard(OUT,3<<30)
    cfg=read(SCOPE);r=read(PRIOR);d=read(R);pkg=read(FILES)
    check(sha(PROOF)=='902bb0ec8f81b12d489d7a5c0aa1e7ad7a0a8414d57b5aa08368712fd46ceaee' and
        read(PROOF)['source']==cfg['source']==sha(PRIOR) and sha(R)==r['source'] and cfg['plan']==sha(PLAN),'版本')
    exceptions=indexes()
    items={tuple(x['key']):x for x in d['records']}
    pairs={tuple(p['mrq']):p['arq'] for p in d['pairs']}
    facts=r['facts']
    headers={};counts={};xml={};anchors={};links={};audit=[]
    for k,t in cfg['tasks'].items():
        h,docs=parse(t,pkg['files'][k])
        headers[k]=h
        if k in exceptions:counts[k]=directory(path(t),h)
        xml[k]=tags(t)
        if k in ASSET:
            title,label,amt,why=ASSET[k]
            check(title in docs['1'] and label in docs['1'] and 0<docs['1'].index(label)-docs['1'].index(title)<2000,'正文 '+k)
            anchors[k]=dict(position=docs['1'].index(label),title=title,label=label,reason=why,display=amt)
        if k in OTHER:
            label,why=OTHER[k]
            check(label in docs['1'],'展示列 '+k)
            anchors[k]=dict(position=docs['1'].index(label),label=label,reason=why)
    versions={}
    for c in cfg['claims']:
        key=tuple(c['key']);m=items[key]
        for i in c['assets']+c['gp']+c['longer']:
            f=facts[i];v=f['raw'];k=v['accn']
            if v['form']!=cfg['tasks'][k]['form']:
                check(i==613 and k=='0001144204-14-066595' and v['form']=='10-K' and
                    cfg['tasks'][k]['form']==headers[k]['form']=='10-K/A','修订版本差异')
                versions[str(i)]=dict(accession=k,companyfacts=v['form'],submission=headers[k]['form'],state='VERSION_CONFLICT')
            check(k in c['accessions'] and v['filed']==cfg['tasks'][k]['filingDate']
                and v['end']==key[-1] and cfg['tasks'][k]['cik']==f['cik']==m['cik'],'表单')
            links[str(i)]=dict(accession=k,matches=match(f,xml[k]))
        for k in c['different']:
            values=[items[tuple(q)] for q in pairs[key] if items[tuple(q)]['possible_id']==k]
            check(len(values)==1 and k in ASSET,'候选申报')
            a=values[0]
            amounts=[x for x in xml[k] if x['tag']=='Assets' and x['end']==a['key'][3] and x['unit']=='USD']
            check(amounts and all(Decimal(x['amount'])==Decimal(a['amount']) for x in amounts) and a['currency']=='USD','资产标签')
            raw=int(a['assets']);reported=int(Decimal(a['amount']));display=anchors[k]['display']
            if key[0]=='VLDR':
                check(raw==display==659544+249560868 and reported==250230712,'展示与标签')
            elif key[0]=='RMCO':
                check(raw==305568+15811165+280875 and display==reported==raw+100000000,'表内矛盾')
            elif key[0]=='ANGX':
                check(a['link_state']=='E' and display==reported!=raw,'身份')
            else:
                check(display==reported=={'SOFI':144584+321595,'ALTG':31665+372422}[key[0]] and raw==1000*display,'单位')
            audit.append(dict(key=a['key'],accession=k,raw=raw,display=display,structured=reported,reason=anchors[k]['reason']))
    check(len(versions)==1 and len(audit)==5 and len(anchors)==11 and len(headers)==34 and len(counts)==8,'分母')
    check({x['end'] for x in xml['0001013762-24-002177'] if x['tag']=='Assets' and Decimal(x['amount'])==3352625}
           =={'2022-12-31','2023-09-30'},'DFNS时点')
    summary=dict(documents=sum(len(h['docs']) for h in headers.values()),listed=sum(len(c['listed']) for c in counts.values()),
        claims=len(cfg['claims']),facts=sum(map(len,xml.values())),matched=len(links))
    doc=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,source=sha(FILES),independent=sha(PROOF),
             summary=summary,versions=versions,headers=headers,counts=counts,xml=xml,anchors=anchors,links=links,audit=audit,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,doc),summary)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
