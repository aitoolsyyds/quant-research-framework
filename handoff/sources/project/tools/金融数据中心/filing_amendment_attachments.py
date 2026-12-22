"""Attribute extra SEC blocks using raw headers, descriptor, sequence, report names and XBRL inputs."""
from collections import Counter,defaultdict
from decimal import Decimal
import hashlib,re
from pathlib import Path
from xml.etree import ElementTree as ET
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_amendment_forms_check import OUT as FORMS,SCOPE,REPORT_OUT,POLICY as BASE
SCRIPT=Path(__file__)
SOURCE=FORMS/'复验-317.json'
OUT=WORK/'修订附件数量归因'/sha(SCRIPT)[:16]
PROOF=OUT/'附件核对.json'
POLICY=dict(BASE,目标='分开文件头计数、多出的结构化报表附件、修订标记和金额变化。',
 核验依据='按行复读原始序号、文件名、类型、IDEA 说明和内容摘要。双向核对 FilingSummary 的报表文件和输入文件。通过原始记录位置绑定金额。',
 判断规则='只有声明范围完整、附加块全部带 IDEA 描述、实际报表和 XBRL 输入逐一匹配、配套文件名称及类型齐备才记录计数差异的原因。保持原回执和严格口径。',
 业务边界='限 317 件筛选出的表单差异申报，不外推至其他报送。不能据此判定修订影响、原件无误或历史可用。')
def one(header,key):
    found=re.findall(rb'(?m)^<'+key+rb'>([^\r\n]+)',header)
    check(len(found)==1,'申报块字段')
    return found[0].decode('ascii')
def explain(data,k,docs):
    starts=list(re.finditer(rb'(?m)^<DOCUMENT>\r?$',data))
    count,=re.findall(rb'(?m)^PUBLIC DOCUMENT COUNT:\s*(\d+)',data[:starts[0].start()])
    count=int(count);n=len(starts)
    ordered=list(docs)==[str(i) for i in range(1,n+1)]
    check(0<count<=n==len(docs) and (count==n or ordered),'申报数量或附加块位置')
    seen=set()
    base=[];extra={};summary=None;reports=[]
    for i,m in enumerate(starts,1):
        block=data[m.end():starts[i].start() if i<n else len(data)]
        head,mark,tail=block.partition(b'<TEXT>');body,end,_=tail.partition(b'</TEXT>')
        seq=one(head,b'SEQUENCE');name=one(head,b'FILENAME');kind=one(head,b'TYPE')
        check(mark and end and seq not in seen and docs[seq]==dict(position=i,name=name,kind=kind,
            body_sha256=hashlib.sha256(body).hexdigest()),'独立申报块比对')
        seen.add(seq)
        if i<=count:
            if kind.startswith('EX-101.'):base.append(name)
            continue
        check(one(head,b'DESCRIPTION')=='IDEA: XBRL DOCUMENT' and name not in extra,'附加块身份')
        extra[name]=kind
        if name=='FilingSummary.xml':
            summary=ET.fromstring(body[body.index(b'<FilingSummary'):body.index(b'</FilingSummary>')+16])
        if re.fullmatch(r'R\d+\.htm',name):reports.append(name)
    if n!=count:
        check(summary is not None and len(base)==6 and len(set(base))==6 and reports,'附加索引缺失')
        check(sorted(x.text for x in summary.findall('./InputFiles/File'))==sorted(base) and
              sorted(set(x.text for x in summary.findall('.//HtmlFileName')))==sorted(reports),'双向附件比对')
        expected={'report.css':'XML','Show.js':'XML','FilingSummary.xml':'XML','Financial_Report.xlsx':'EXCEL',k+'-xbrl.zip':'ZIP'}
        if 'Financial_Report.xls' in extra:expected['Financial_Report.xls']='EXCEL'
        expected.update({a:'XML' for a in reports})
        check(expected==extra,'未解释块')
    check(seen==set(docs),'块遗漏')
    return dict(sequential=ordered,count=count,physical=n,extra=len(extra),reports=len(reports),inputs=sorted(base))
def run():
    guard(OUT,2<<30)
    cfg=read(SCOPE);result=read(SOURCE)
    check(sha(SOURCE)=='572e02f5ca7233fb35d536eac4262dc4d0db1812a68b8753ddb94ebfb11e3ce7'
       and sha(SCOPE)==result['binding'] and sha(REPORT_OUT)==result['source'] and sha(PLAN)==cfg['plan']
       and not result['eligible'] and not result['missing'],'范围')
    records=defaultdict(dict)
    for x in cfg['rows']:records[x['revised']][x['rid']]=x
    check(len(records)==317 and set(records)==set(result['files']) and sum(map(len,records.values()))==len(cfg['rows'])==758,'完整性')
    files={};counts=Counter();amounts=Counter()
    for k,digest in result['files'].items():
        path=FORMS/(k+'.json');doc=read(path);h=doc['header'];labels=doc['labels'];ref=doc['receipt']
        raw=Path(ref['path']).read_bytes()
        check(sha(path)==digest and hashlib.sha256(raw).hexdigest()==ref['digest'] and h['submission']==k,'回执')
        item=explain(raw,k,h['docs'])
        check(h['checks']['documents']==(item['extra']==0) and all(v for a,v in h['checks'].items() if a!='documents'),'原计数')
        form=h['form'];flag,=labels['AmendmentFlag'];label,=labels['DocumentType']
        check(form.endswith('/A') and label==form[:-2] and flag in ('true','false'),'表单')
        mapping=records[k];changed=[]
        for row in doc['results']:
            x=mapping.pop(row['rid'])
            check(x['fact_form']==label and x['form']==form and row['status']=='MATCH' and
                row['changed']==(Decimal(x['candidate'])!=Decimal(x['raw_value'])),'绑定')
            if row['changed']:changed.append(x['rid'])
        check(not mapping,'遗漏')
        counts[flag]+=1;amounts[flag]+=len(changed)
        files[k]=dict(item,source=digest,flag=flag,form=form,document_type=label,changed=changed)
    totals={a:sum(x[a] for x in files.values()) for a in ('count','physical','extra','reports')}
    totals.update(different=sum(bool(x['extra']) for x in files.values()),changed_filings=sum(bool(x['changed']) for x in files.values()))
    check(totals['different']==145 and totals['extra']==10620 and totals['reports']==9789 and sum(amounts.values())==95,'覆盖差异')
    data=dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=sha(SOURCE),files=files,
       totals=totals,flags=dict(counts),changed=dict(amounts),applied=0,eligible=False)
    OUT.mkdir(parents=True,exist_ok=True)
    print(save_new(PROOF,data),totals,counts,amounts);check(read(PROOF)==data,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
