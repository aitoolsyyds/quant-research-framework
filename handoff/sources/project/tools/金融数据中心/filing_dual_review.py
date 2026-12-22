"""Verify all four dual-flag issuers against original statements, flow periods and the quarterly extract."""
import re
from pathlib import Path
from decimal import Decimal
from xml.etree import ElementTree as ET
from collections import Counter,defaultdict
from center import M,V,check,guard,sha,read,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from filing_dual_sources import SCOPE,REPORT as ORIG,path,POLICY as BASE
from filing_dual_indexes import indexes
from filing_period_index import BAL,FLOW
from merger_periods import SCREEN
from merger_filings_review import clean
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'期末币种原件核对'/sha(SCRIPT)[:16]
REPORT=OUT/'披露报表.json'
POLICY=dict(BASE,目标='分开真日期与季包归整、实际币种与名册币种、已报告期间与四季度差额。',
 判断规则='从原件读取本文、附件、报表日和无分部XBRL项目。仅比较同标签、同日和货币的金额，跨期间相同金额不直接认定季报。每项保留单位与原始定位。',
 业务边界='ERF 实际截止日与提交索引有冲突。折算比例线索没有汇率来源。THI 原始XML有两处换行，仅在内存中重接断开的实体引用，原件、缺陷和交叉对照保留，未改任何原始文件。',
 独立验收='逐行核对三个字段、年度和季度期间及流量，展示列与XML分别查找。核对完整申报头、目录、文档摘要、归整日期和历史引用。')
def tags(row):
    out=[]
    for block in path(row).read_bytes().split(b'<DOCUMENT>')[1:]:
        h,raw=block.split(b'<TEXT>',1)
        if not (b'<TYPE>EX-101.INS' in h or re.search(rb'(?im)^<FILENAME>.*_htm\.xml',h)):continue
        seq=re.search(rb'(?m)^<SEQUENCE>(\d+)',h)[1].decode()
        raw=raw.split(b'</TEXT>',1)[0].strip()
        if raw.startswith(b'<XML>'):raw=raw[5:raw.rindex(b'</XML>')].strip()
        if raw.startswith(b'<XBRL>'):raw=raw[6:raw.rindex(b'</XBRL>')].strip()
        try:root=ET.fromstring(raw)
        except ET.ParseError:
            check(row['accessionNumber']=='0001193125-10-256584' and raw.count(b'&\nlt;')==raw.count(b'&a\nmp;')==1,'原始 XML')
            # Parse a transient projection of the two split entities; retain the untouched exhibit.
            root=ET.fromstring(raw.replace(b'&\nlt;',b'&lt;').replace(b'&a\nmp;',b'&amp;'))
        for element in root.iter():
            if element.text:element.text=element.text.strip()
        names={e.get('id'):e for e in root.findall('{*}context')}
        units={e.get('id'):e for e in root.findall('{*}unit')}
        for i,v in enumerate(root):
            tag=v.tag.split('}')[-1]
            if tag not in BAL+FLOW or v.text is None or 'contextRef' not in v.attrib:continue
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
    check('1' in listed and all(re.fullmatch(r'R[1-9][0-9]*\.(htm|xml)',v) or v in
          {'defnref.xml','Show.js','report.css','FilingSummary.xml','MetaLinks.json','Financial_Report.xls','Financial_Report.xlsx',f.stem+'-xbrl.zip'} for v in others.values()),'目录与展示文件')
    return dict(path=str(p),digest=sha(p),reported=head,actual=len(h['docs']),listed=listed,other=others,status='COUNT_UNRESOLVED')



def run():
    guard(OUT,3<<30)
    exceptions=indexes()
    cfg=read(SCOPE)
    pkg=read(ORIG)
    master=read(SCREEN)
    fs=[f for f,h in master['partitions'].items() if '/fundamentals/' in f]
    check(len(fs)==37 and all(sha(Path(f))==master['partitions'][f] for f in fs),'财务源')
    with connect() as db:
        db.read_parquet(fs,hive_partitioning=False).create_view('f')
        cur=db.execute("""select ticker,dimension,date,reportperiod,assets,liabilities,equity,gp,revenue,cor,fxusd
            from f where ticker in ('ERF','THI','DTEAF','BGICF')""")
        names=[c[0] for c in cur.description]
        values={r[:4]:dict(zip(names[4:],r[4:])) for r in cur.fetchall()}
    headers={};xml={};totals=Counter();displays={};counts={};ids={};evidence=[]
    for k,t in cfg['tasks'].items():
        h,docs=parse(t,pkg['files'][k])
        check(all(v for key,v in h['checks'].items() if key!='documents'),'申报头')
        headers[k]=h
        if k in exceptions:counts[k]=directory(path(t),h)
        tab=tags(t);xml[k]=tab
        rows=[v for v in cfg['rows'] if v['possible_id']==k]
        code=rows[0]['ticker']
        end=t['reportDate'] if code!='ERF' else '2013-12-31'
        seq='3' if code=='ERF' else '1'
        body=docs[seq]
        asset=next(x for x in rows if x['field']=='assets')
        number=int(Decimal(asset['amount']))
        check(number%1000==0,'精度')
        shown=re.search(r'(?i)\btotal assets\s*\$?\s*'+re.escape(format(number//1000,','))+r'\b',body)
        currency=re.search(r'(?i)Canadian dollars|CDN\$ thousands',body)
        scale=re.search('(?i)thousands',body)
        check(shown and currency and scale,'原件展示 '+k)
        if code=='ERF':
            check('Consolidated Balance Sheets (CDN$ thousands) Note December 31, 2013 December 31, 2012' in body and t['reportDate']=='2013-12-30','期间')
        displays[k]=dict(seq=seq,position=shown.start(),amount=shown[0],currency=currency.start(),scale=scale.start(),
          xml_end=end,quarterly_period=asset['period'],reported=t['reportDate'],body=h['docs'][seq]['body_sha256'])
        for v in rows:
            key=(code,v['dimension'],v['date'],v['reportperiod'])
            y=values[key]
            check(v['currency']=='USD' and v['unit']=='CAD' and v['original']==y[v['field']] and y['fxusd']=='1.0','名册')
            related=[i for i,x in enumerate(tab) if x['tag']==v['tag'] and x['end']==end and not x['start'] and x['unit']=='CAD']
            check(related and all(Decimal(tab[i]['amount'])==Decimal(v['amount']) for i in related),'余额原件')
            raw=Decimal(v['original'])
            check((raw*4==Decimal(v['amount'])*3) if code=='ERF' else raw==Decimal(v['amount']),'声明金额')
            totals['date_conflict' if end!=key[3] else 'date_supported']+=1
            totals['amount_equal' if raw==Decimal(v['amount']) else 'raw_differs']+=1
            evidence.append(dict(key=list(key),field=v['field'],accession=k,xml=related,pack=v['pack'],num_line=v['num_line']))
            ids[key]=k
    flows=[]
    for key,k in sorted(ids.items()):
        x=values[key];cutoff=displays[k]['xml_end']
        slots=[i for i,f in enumerate(xml[k]) if f['end']==cutoff and f['start'] and f['tag'] in FLOW]
        check(all(xml[k][i]['unit']=='CAD' for i in slots),'流量币种')
        found=[]
        for i in slots:
            v=xml[k][i]
            if v['tag']=='GrossProfit' and x['gp'] and Decimal(v['amount'])==Decimal(x['gp']):found.append(i)
        flows.append(dict(key=list(key),accession=k,values=x,flow=slots,direct_gp=found))
    check(len(flows)==80 and len(evidence)==163 and len(xml)==35 and len(counts)==17,'范围')
    annual=next(x for x in flows if x['key'][:2]==['ERF','ARY'])
    check(int(annual['values']['revenue'])*4==1310602000*3 and any(xml[annual['accession']][i]['tag']=='Revenues' and
          Decimal(xml[annual['accession']][i]['amount'])==1310602000 for i in annual['flow']),'另核收入')
    info=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,files=sha(ORIG),scope=sha(SCOPE),origin=sha(SCREEN),
        headers=headers,counts=counts,xml=xml,displays=displays,fields=evidence,flows=flows,stats=dict(totals),eligible=False,corrected=0,
        parser_exceptions={'0001193125-10-256584':['&\\nlt;','&a\\nmp;']})
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,info),totals,len(flows),sum(bool(r['direct_gp']) for r in flows))
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
