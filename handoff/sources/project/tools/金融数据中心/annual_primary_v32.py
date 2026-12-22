"""07T P1. Verify exact annual faces against the raw filing without backdating the newly received original."""
from calendar import monthrange
from datetime import date
from tempfile import TemporaryDirectory
from pathlib import Path
import re,html,sys
from annual_scope_v32 import OUT as ARCH,CUTOFF,ANNUAL,validate,rows,sha,check,read,write,csvfile,task_check,record,M,guard,external_output_lock,clock
from terminal_docs_v32 import RAW,verify_doc,fetch
import xml.etree.ElementTree as ET
from decimal import Decimal as D
def facts(p,r,start):
    root=ET.parse(p)
    def value(e):return ''.join(e.itertext()).replace('\u200b','').strip()
    ctx=set()
    for v in root.findall('.//{*}context'):
        ci=v.findtext('.//{*}identifier')
        if (ci and int(ci)==int(r['CIK']) and v.find('.//{*}segment') is None and v.find('.//{*}scenario') is None
             and v.findtext('.//{*}startDate')==start and v.findtext('.//{*}endDate')==r['截止期间']):
            ctx.add(v.get('id'))
    usd={v.get('id') for v in root.findall('.//{*}unit') if len(v)==1 and v.findtext('{*}measure','').endswith(':USD')}
    for x in root.findall('.//{*}nonFraction'):
        if x.get('contextRef') not in ctx or x.get('unitRef') not in usd:continue
        s=value(x).replace(',','').strip()
        if not s or not s.replace('.','').isdigit():continue
        v=D(s)*D(10)**int(x.get('scale','0'))
        yield x.get('name'),-v if x.get('sign')=='-' else v,x.get('id'),x.get('scale','0'),x.get('contextRef')

SCRIPT=Path(__file__).resolve()
OUT=ARCH/('原件逐席-'+sha(SCRIPT)[:12])
REPORT=OUT/'原件核对.json'
SOURCE='68e052bfd99a947ae2aba99880b4fb176607116da25d5b7678aa2887155311eb'
# Short anchors point to the actual statement or cost policy. They are not used to amend amounts.
NOTES={
 'WINA':('Cost of merchandise sold','分项','总收入含特许权使用费、租赁等，成本行只写商品，不能据此确认合并毛利。'),
 'BCRX':('Cost of product sales includes the cost of producing inventory','分项','收入含许可及其他收入，成本主要对应产品。'),
 'CPIX':('Cost of products sold consists principally','分项','净收入含其他收入，产品成本针对产品采购。'),
 'PBYI':('Cost of sales consists of third-party manufacturing','分项','总收入含特许权收入。成本列 NERLYNX 生产、运费和许可等，未证明涵盖全部收入。'),
 'NVAX':('Cost of sales includes cost of raw materials','分项','收入含许可、特许权等，成本政策以产品销售为主。'),
 'MKTW':('Cost of revenue is exclusive of depreciation and amortization','另列','收入含关联方收入，折旧摊销另列。'),
 'KNSA':('Collaboration expenses consist of Regeneron','另列','当期是产品收入。产品成本之外另列合作分成及合作协议下的产品销售成本。'),
 'CBRL':('Cost of goods sold (exclusive of depreciation and rent)','另列','餐饮和零售两项成本可加总，折旧、租金不在该成本行，人工另列。'),
 'EVER':('Cost of revenue is comprised primarily','收入成本','平台与引流服务的收入成本有明确说明，销售营销另列。未列合并毛利。'),
 'NRDS':('Cost of revenue consists primarily of amortization','收入成本','列软件与技术摊销、信用评分等收入成本，营销另列。未列合并毛利。'),
}
EXCEPT={
 'LAMR':'同一申报含多个主体，保留主体区分。','TRIP':'主表成本标签排除折旧、损耗和摊销。','CMPR':'同一个成本字段对应多行，禁止重复相加。',
 'LLYVA':'主表与标准成本标签不同，需核含股权激励的成本。','TONX':'主表成本标签排除折旧及摊销。','SERA':'主表成本使用自定义排除项，不能直接按同名指标合并。'}
def fourth_month(period):
    d=date.fromisoformat(period)
    y,m=divmod(d.year*12+d.month-1+4,12)
    return date(y,m+1,monthrange(y,m+1)[1])

def check_filing(p,r,source):
    starts={e.split('|')[1] for col in ('SEC收入候选','SEC成本候选') for e in source[col].split(';')}
    start,=starts
    values=list(facts(p,r,start))
    proofs=[]
    for col in ['收入','成本']:
        labels={'us-gaap:'+v.split('|')[0] for v in source['SEC'+col+'候选'].split(';')}
        hits=[[k,str(v),i,s,c] for k,v,i,s,c in values if k in labels]
        check(hits and {D(x[1]) for x in hits}=={D(source['供应商'+col])},r['代码']+' '+col)
        proofs.append(hits)
    check(D(proofs[0][0][1])-D(proofs[1][0][1])==D(source['核对用推导毛利'].removeprefix("'")),'difference')
    return proofs

def run(download):
    task_check()
    validate(ARCH,'列示回读.json',SOURCE)
    table=rows(ARCH/'年报列示核对.csv')
    facts0={r['永久ID']:r for r in rows(ANNUAL/'逐股年报核对.csv')}
    notes=[['新增席位','代码','永久ID','类型','处理说明','收入USD','成本USD','收入行','成本行','原件检索词','SEC接收UTC','本轮原件收件UTC','原件URL','复核级别']]
    times=[['代码','原报期末','另报编号','另报期末','另报期末后第四个月末','结论']]
    evidence={}
    for r in table:
        t=r['代码']
        if r['后续年报或修订']:
            for v in r['后续年报或修订'].split(';'):
                acc,form,period=v.split()
                day=fourth_month(period)
                check(form=='10-K' and period>r['截止期间'] and day>=CUTOFF.date(),'new filing needs review')
                times.append([t,r['截止期间'],acc,period,str(day),'首个后续交易日尚未来到，不替换原报'])
        if not r['新增席位'] and r['金额复核']=='同表唯一金额匹配':continue
        a=facts0[r['永久ID']]
        rel=r['原件路径']
        check(rel.split('/')[:2]==[a['CIK'],a['申报编号'].replace('-','')] and a['代码']==t,'identity')
        p=RAW/rel
        if not p.exists():
            check(download and not p.with_suffix('.part').exists() and not p.with_suffix('.htm.json').exists(),'missing '+t)
            guard(p,3<<30)
            fetch(rel)
        rec=verify_doc(rel)
        check(clock(rec['at'])>CUTOFF,'receipt not a historical signal')
        proof=check_filing(p,r,a)
        if r['新增席位']:
            term,kind,info=NOTES[t]
            s=' '.join(html.unescape(re.sub('<[^>]+>',' ',p.read_text())).replace('\u200b',' ').split())
            check(term.lower() in s.lower(),'policy '+t)
        else:
            term,kind,info='','主表待核',EXCEPT[t]
        evidence[t]=dict(relative=rel,original=rec,source=a['申报编号'],matches=proof,kind=kind)
        notes.append([r['新增席位'],t,r['永久ID'],kind,info,a['供应商收入'],a['供应商成本'],r['收入行'],r['成本行'],
                      term,r['SEC接收UTC'],rec['at'],'https://www.sec.gov/Archives/edgar/data/'+rel,'C 级，未纳入直接毛利榜'])
    check(len(times)==9 and set(evidence)==NOTES.keys()|EXCEPT.keys() and len(notes)==17,'scope')
    guard(OUT)
    with TemporaryDirectory(dir=ARCH) as td:
        tmp=Path(td)/'primary'
        tmp.mkdir()
        csvfile(tmp/'新增席位及报表例外.csv',[notes[0]]+sorted(notes[1:],key=lambda v:(not v[0],v[0])))
        csvfile(tmp/'较新年报锚点.csv',times)
        result=dict(code=sha(SCRIPT),source=SOURCE,grade='C',formal=False,returns_read=False,primary=evidence,
           policy='金额与单位核对独立实现，原件后取，只验证口径。相同申报多种格式不增加独立来源。推导仅供对照。',
           files={p.name:sha(p) for p in tmp.iterdir()})
        write(tmp/REPORT.name,result)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==result and all(sha(OUT/k)==v for k,v in result['files'].items()),'readback')
        record('03',REPORT)
        print(REPORT,sha(REPORT),len(notes)-1,len(times)-1)
if __name__=='__main__':
    check(sys.argv[1:] in ([],['--fetch']),'mode')
    with external_output_lock(M/'V3.2.lock'),external_output_lock(M/'SEC新增历史包.lock'):
        run(len(sys.argv)>1)
