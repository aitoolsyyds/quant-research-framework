"""Reconcile selected amendment notes with original file positions and statement subtotals."""
from pathlib import Path
from decimal import Decimal
from center import M,V,check,guard,external_output_lock,read,sha
from governance import RULE,PLAN,WORK
from evidence import save_new
from symbol_documents import parse
from filing_amendment_review import OUT as DOCS,REPORT,SOURCE,TRACE,POLICY as BASE
from filing_flow_statement import Reader
from filing_statement_prior_check import numeric
from filing_flow_fragments import probe
def rows(t,ref):
    h,texts=parse(t,ref)
    doc=h['docs'][h['primary'][0]]
    html=Path(ref['path']).read_bytes().split(b'<DOCUMENT>')[doc['position']].split(b'<TEXT>')[1].split(b'</TEXT>')[0]
    r=Reader();r.feed(html.decode('utf-8','replace'));r.close()
    return r.rows

SCRIPT=Path(__file__)
OUT=WORK/'修订原因复核'/sha(SCRIPT)[:16]
PROOF=OUT/'原件复查.json'
POLICY=dict(BASE,独立验收='锁定两处原件解析失败、单位说明与更正实例、真实收入重述及三组报送版本。直接查报表单位、行、组成项和修订说明。原报和后来修订分别保存，不推定收到时点、身份连续或下游有效。',
 修复方法='对 KMB 两版用既有旁路核对两种 XML 读取和原始偏移。修订原因和方向仅限已复核字段，保留解析失败，不能修改原件。')
def run():
    guard(OUT,2<<30)
    check(sha(REPORT)=='daefb316235d41d8ffc5d88fd68c0492b2af6b9140e6aaae9d0a2d2ef96797fb','前件')
    src=read(REPORT);files=read(SOURCE)['files']
    check(sha(TRACE)==src['binding']['trace'] and sha(SOURCE)==src['binding']['source'],'输入')
    f={v['ordinal']:v for v in read(TRACE)['fields']};visited={};notes={};fragments={};tables={};full={}
    for k,h in src['files'].items():
        p=DOCS/(k+'.json');check(sha(p)==h,'回执')
        b=read(p);t=b['task'];ref=files[k]['ref']
        if not (set(b['targets']) & {19,20,21,125,126,127,128,129,130,197,265,266,279,313,314}):continue
        check(sha(Path(ref['path']))==ref['digest'],'原件')
        visited[k]=b
        hd,txt=parse(t,ref);full[k]=txt[hd['primary'][0]]
        check(full[k][b['offset']:b['offset']+1900]==b['excerpt'],'说明')
        if t['cik']=='0000055785':
            check(b['xml']['status']=='PARSE_REVIEW','结构异常')
            amended=t['form'].endswith('/A')
            targets=[dict(tag=r['tag'],ordinal=i,cik=r['cik'],item=r['key'][4],start=r['begin'],end=r['key'][3],
                ns='us-gaap',unit='USD',reference=r['ar' if amended else 'xml']) for i,r in f.items() if 19<=i<=21]
            fragments[k]=probe(t,ref,targets)
    def note(k,*strings):
        x=visited[k]['excerpt']
        check(all(s.lower() in x.lower() for s in strings),'修订说明 '+k)
        notes[k]=x
    def table(k,a,z):
        r=rows(visited[k]['task'],files[k]['ref'])
        tables[k]={str(i):r[i] for i in range(a,z)}
        return r
    def value(i,x,name='ar'):check(Decimal(f[i][name])==x,'原始值 '+str(i))
    check(len(fragments)==2 and all(len(x['facts'])==3 for x in fragments.values()),'KMB 两版')
    note('0000055785-10-000026','corrected Exhibit 101','are stated in millions')
    for k,ids in [('0001193125-14-002884',[127,128,129,130]),('0001193125-14-002872',[125,126])]:
        note(k,'data reported in thousands of dollars without identifying the data')
        x=visited[k]['xml']
        check([v['ordinal'] for v in x['facts'] if v['status']=='AS_VENDOR']==ids,'IESC')
        for i in ids:
            value(i,1000*Decimal(f[i]['xml']))
    a,b='0001062993-15-002728','0001062993-16-007038'
    note(b,'Form 10-Q/A','March 31, 2015')
    for k,i,amount in [(a,78,37116),(b,91,37851)]:
        r=table(k,i-8,257 if k==b else i+1)
        check('CONSOLIDATED STATEMENTS OF OPERATIONS (In thousands' in full[k] and r[i-7]=='2015 2014'
             and r[i].startswith('Total revenue') and numeric(r[i])[0]==amount==sum(numeric(r[j])[0] for j in range(i-3,i)),'收入分项')
    check('Reported Adjustments Restated' in r[250] and numeric(r[255])[:3]==[1248,735,1983] and
       numeric(r[256])[:3]==[37116,735,37851] and 37116+735==37851,'调整桥')
    value(197,37116000);value(197,37851000,'mr')
    check(f[197]['acc']==a and any(j['ordinal']==197 and [h['value'] for h in j['hits']]==['37851000'] for j in visited[b]['xml']['facts']),'修订实例')
    note('0001445305-14-002327','corrected Exhibits 31.1 and 31.2','there are no other changes')
    for i in (265,266):
        k=f[i]['acc'];r=table(k,405,466)
        check(numeric(r[405])==[-5382,-4566,-9948] and numeric(r[465])[0]==9948==5382+4566,'成本')
        value(i,9948000);value(i,-9948000,'xml')
    note('0001668438-22-000027','submit the Interactive Data File')
    for k,i in [('0001668438-22-000015',649),('0001668438-22-000027',662)]:
        r=table(k,i-4,i+2)
        check('2021 A$' in r[i-3] and 'Cost of sales' in r[i] and numeric(r[i])[0]==-149447
          and numeric(r[i-1])[1]+numeric(r[i])[0]==numeric(r[i+1])[0]==43666,'澳元成本')
    value(279,149447);value(279,-149447,'xml')
    note('0001171843-25-005486','solely to submit the Interactive Data File')
    for k,i in [('0001171843-25-005448',519),('0001171843-25-005486',523)]:
        r=table(k,i-3,i+3)
        check('2025 2025' in r[i-3] and 'HK$' in r[i-2] and r[i-2].count('000')==4 and
           [numeric(r[j])[-2] for j in range(i,i+3)]==[53757,-33834,19923] and 53757-33834==19923,'港元千元')
    for i,v in [(313,19923),(314,53757)]:value(i,v*1000);value(i,v,'xml')
    result=dict(policy=POLICY,program=sha(SCRIPT),source=sha(REPORT),version=RULE,plan=sha(PLAN),snapshot=V,
        notes=notes,fragments=fragments,tables=tables,documents={k:src['files'][k] for k in visited},
        findings={'KMB':[19,20,21],'IESC':[125,126,127,128,129,130],'NRTSF':dict(before=37116000,adjustment=735000,after=37851000,ordinal=197),
           'NSLPQ':'只改认证附件，成本符号与文件类型待核','IMTE':'年报原件与第二次修订成本行相同，其他修订另核',
           'BMHL':'主表同值，结构化单位差异与附件数待核'},eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),len(visited),len(notes),len(tables));check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
