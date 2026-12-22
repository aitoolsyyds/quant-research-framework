"""Inspect merger and exceptional filings. Do not infer an instrument, accounting lineage or freshness from the ticker."""
from pathlib import Path
from collections import Counter
from datetime import datetime
from decimal import Decimal
import re,hashlib
from xml.etree import ElementTree as ET
from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from merger_source import REPORT as ORIGINAL,SCOPE as INPUT,POLICY as BASE
from filing_variants import SCOPE as EXPANDED, REPORT as EXT
from symbol_filings import accepted,path
from symbol_documents import parse
from first_price_disclosure_check import clean
SCRIPT=Path(__file__)
OUT=WORK/'会计主体与补充披露'/sha(SCRIPT)[:16]
REPORT=OUT/'申报复核.json'
POLICY=dict(BASE,目标='按提交原件核实前身资产、会计收购方、特殊表单和申报目录。按发行公司与合并后经营主体分开原值。',
 范围='合并取证31件与首价及代码衍生表单8件共一件交叠。完整申报和目录逐件核对。',
 判断规则='原始美元总资产只取报告日同主体无维度语境。数值与原表核对。年报修订不自动替代。头部计数与目录独立记录。',
 独立验收='从原始内联标签、展示表格、文件结构和二次检索验证。申报目录与原件同源，不能替代其他来源。')
ANCHORS={
 '0001140361-21-015200':('12','FYBR','expected to commence trading','May 4, 2021','FORECAST'),
 '0001193125-15-347176':('10','LIVN','LivaNova shares began trading today on NASDAQ','October 19, 2015','REPORTED'),
 '0001628280-22-030896':('1','DRS','Company Common Stock will trade on The Nasdaq',None,'FUTURE_NO_DATE'),
 '0001140361-22-021054':('2','AZPN','previous stock ticker symbol',None,'SUCCESSOR_SAME_CODE'),
 '0001104659-25-042489':('2','LIMN','expected to commence trading','May 1, 2025','FORECAST'),
 '0001213900-26-124598':('12','Everli','Everli has been determined to be the accounting acquirer',None,'ACCOUNTING_ACQUIRER'),
 '0001829126-26-012883':('24','Vesicor','Legacy Vesicor has been determined to be the accounting acquirer',None,'ACCOUNTING_ACQUIRER')}
def sources():
    check(sha(ORIGINAL)=='40f43ba0156c7bee8ae29def70a27aad28953580fed3f203e1b9d95c82aa9f84' and
          sha(EXT)=='25c7c4166152982ada3212a27d02e875d4b5ed2d7eb58e3ff5077efc819ded58','原申报')
    rows={};refs={}
    for doc,src in [(ORIGINAL,INPUT),(EXT,EXPANDED)]:
        manifest=read(doc)
        cfg=read(src)
        check(manifest['binding']==sha(src) and cfg['plan']==sha(PLAN) and cfg['tasks'].keys()==manifest['files'].keys(),'快照')
        for name,r in cfg['tasks'].items():
            key=r['accessionNumber']
            check(rows.setdefault(key,r)==r and refs.setdefault(key,manifest['files'][name])==manifest['files'][name],'交集原件')
    check(len(rows)==38,'完整申报')
    return rows,refs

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
          {'Show.js','report.css','FilingSummary.xml','MetaLinks.json','Financial_Report.xlsx',f.stem+'-xbrl.zip'} for v in others.values()),'目录与展示文件')
    return dict(path=str(p),digest=sha(p),reported=head,actual=len(h['docs']),listed=listed,other=others,status='COUNT_UNRESOLVED')

def financials(f,r,h,primary):
    entries=[]
    for block in f.read_bytes().split(b'<DOCUMENT>')[1:]:
        if not re.search(rb'(?im)^<FILENAME>.*_htm\.xml',block):continue
        seq=re.search(rb'(?m)^<SEQUENCE>(\d+)',block)[1].decode()
        raw=block.split(b'<TEXT>',1)[1].split(b'</TEXT>',1)[0].strip()
        if raw.startswith(b'<XML>'):raw=raw[5:raw.rindex(b'</XML>')].strip()
        root=ET.fromstring(raw)
        for value in root.findall('{*}Assets'):
            if not value.tag.startswith('{http://fasb.org/us-gaap/'):continue
            ctx=value.attrib['contextRef'];uid=value.attrib['unitRef']
            context,=[v for v in root.findall('{*}context') if v.get('id')==ctx]
            unit,=[v for v in root.findall('{*}unit') if v.get('id')==uid]
            if context.findtext('.//{*}instant')!=r['reportDate'] or context.find('.//{*}segment') is not None or context.find('.//{*}scenario') is not None:continue
            check(context.findtext('.//{*}identifier')==r['cik'] and len(unit)==1 and unit.findtext('{*}measure')=='iso4217:USD','主体或单位')
            amount=Decimal(value.text)
            check(amount==int(amount) and amount>0 and value.get('decimals') in ('0','INF'),'精度')
            label=re.search(r'(?i)\btotal assets\s*\$?\s*'+format(int(amount),',')+r'\b',primary)
            check(label is not None,'原表 '+r['accessionNumber'])
            entries.append(dict(value=str(int(amount)),period=r['reportDate'],decimals=value.get('decimals'),unit='USD',
               seq=seq,context=ctx,ordinal=h['docs'][seq]['position'],raw_text_position=label.start()))
    check(len(entries)==int(not r['form'].endswith('/A')),'报告期资产 '+r['accessionNumber'])
    return entries

def run():
    guard(OUT,3<<30)
    tasks,refs=sources()
    counts=Counter()
    headers={};alerts={};claims={};assets={}
    for k,r in sorted(tasks.items()):
        f=path(r)
        check(accepted(r)==refs[k],'文件绑定')
        h,p=parse(r,refs[k])
        check(all(v for name,v in h['checks'].items() if name!='documents'),'头 '+k)
        if not h['checks']['documents']:alerts[k]=directory(f,h)
        headers[k]=h
        counts[r['form']]+=1
        if r['form'].startswith('10-'):
            assets[k]=financials(f,r,h,p[h['primary'][0]])
        if k in ANCHORS:
            seq,subject,anchor,day,kind=ANCHORS[k]
            text=p[seq]
            position=text.index(anchor)
            context=text[max(0,position-1050):position+480]
            if subject=='LIVN':
                check('LivaNova Begins Trading on NASDAQ' in text[:150] and 'October 19, 2015' in text[:150]
                    and 'NASDAQ, LSE: LIVN' in text[:200] and position==1296,'新闻稿日期与证券')
                context=text[:position+len(anchor)]
            check(subject in context and (not day or day in context),'表述 '+k)
            claims[k]=dict(subject=subject,sequence=seq,position=position,kind=kind,phrase=anchor,date=day,
                discrepancy=k in alerts,received=r['acceptanceDateTime'],body=h['docs'][seq]['body_sha256'])
    check(len(alerts)==16 and len(assets)==23 and claims.keys()==ANCHORS.keys(),'范围')
    report=dict(program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,origin=sha(ORIGINAL),supplement=sha(EXT),
       forms=dict(counts),headers=headers,counts=alerts,claims=claims,assets=assets,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,report),sum(len(v['docs']) for v in headers.values()),sum(len(v['listed']) for v in alerts.values()),sum(map(len,assets.values())))
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
