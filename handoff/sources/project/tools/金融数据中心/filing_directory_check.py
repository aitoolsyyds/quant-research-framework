"""Second implementation: parse EDGAR table cells and SGML document descriptors without the first scanner."""
import re
from collections import Counter
from html.parser import HTMLParser
from pathlib import Path
from center import M,V,guard,sha,read,check,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from filing_directory_match import REPORT,INDEX,inputs,FULL,POLICY as BASE
SCRIPT=Path(__file__)
PROOF=WORK/'申报目录逐项复现'/sha(SCRIPT)[:16]/'复查.json'
POLICY=dict(BASE,独立验收='HTML 事件依序读取目录，完整 SGML 头部和文件块依序读取并独立关联序号与名称。对照时钟原文、文件数、展示附件和所有未解释差异。')
class Page(HTMLParser):
    def __init__(self):
        super().__init__()
        self.all=[];self.cols=[];self.active=False;self.rows=[]
    def handle_starttag(self,t,attrs):
        if t=='tr':self.cols=[]
        if t=='td':self.active=True;self.cols.append([])
    def handle_data(self,data):
        self.all.append(data)
        if self.active:self.cols[-1].append(data)
    def handle_endtag(self,t):
        if t=='td':self.active=False
        if t=='tr' and self.cols:self.rows.append([' '.join(' '.join(s).split()) for s in self.cols])

def inspect(k,p,v):
    f=p.with_name(k+'.txt')
    check(v['page']==sha(p) and v['raw']==sha(f) and v['meta']==sha(p.with_suffix('.htm.json')) and
        v['source']==sha(f.with_suffix('.txt.json')),'文件摘要')
    page=Page();page.feed(p.read_bytes().decode('latin1'));page.close()
    body=' '.join(' '.join(page.all).split())
    raw=f.read_bytes()
    head=raw[:raw.index(b'<DOCUMENT>')].decode('latin1')
    stamp=re.search(r'<ACCEPTANCE-DATETIME>(\d{14})',head)[1]
    n=int(head.split('PUBLIC DOCUMENT COUNT:')[1].split()[0])
    check(('Documents '+str(n)+' ') in body and 'Accepted '+v['stamp'] in body and n==v['declared'] and
        v['header_agrees']==(''.join(ch for ch in v['stamp'] if ch.isdigit())==stamp),'申报头 '+k)
    sections={};renders=set()
    for block in re.finditer(rb'(?sm)^<DOCUMENT>\r?\n(.*?)^</DOCUMENT>\s*$',raw):
        header,_,tail=block[1].partition(b'<TEXT>')
        tags=dict(re.findall(r'(?m)^<(\w+)>([^\r\n]+)',header.decode('latin1')))
        seq=tags['SEQUENCE'].strip();name=tags['FILENAME'].strip()
        check(seq not in sections,'重复附件')
        sections[seq]=[name,tags['TYPE'].strip()]
        if name=='FilingSummary.xml':
            renders.update(x.decode() for x in re.findall(rb'>(R[0-9]+\.(?:htm|xml))<',tail))
    listed={}
    for row in page.rows:
        if not row[0].isdigit():continue
        check(row[0] not in listed,'重复目录')
        listed[row[0]]=[row[2].split()[0],row[3]]
    check(len(sections)==v['container'] and listed==v['listed'] and all(sections.get(i)==row for i,row in listed.items()),'目录映射 '+k)
    check(set(v['extra'])==set(sections)-set(listed) and not v['missing_renders'] and not v['unmatched_inputs'] and not v['issues'],'补充文件')
    for s,(name,kind,role) in v['extra'].items():
        check([name,kind]==sections[s],'附件')
        if role=='REFERENCED_RENDER':check(name in renders and kind=='XML','展示件')
        else:check(role=='SUPPORT' and name in {'Show.js','report.css','FilingSummary.xml','defnref.xml','Financial_Report.xls',
                       'Financial_Report.xlsx','MetaLinks.json',k+'-xbrl.zip'},'补充文件类型')
    if len(sections)==n:status='HEADER_EQUALS_CONTAINER'
    elif sorted(map(int,listed))==list(range(1,n+1)):status='HEADER_EQUALS_DIRECTORY'
    else:status='COUNT_REVIEW'
    check(status==v['state'],'计数策略')
    return status
def run():
    guard(PROOF,3<<30)
    d=read(REPORT)
    check(sha(REPORT)=='d4c01a55322aa1cbfc9d5c36de3d6a3737a9c4def7e7e39d150924d8b1f25e05'
      and sha(INDEX)==d['binding'] and sha(FULL)==d['source'] and d['plan']==sha(PLAN),'版本')
    cases=inputs();check(cases.keys()==d['items'].keys(),'范围')
    matrix=Counter();unresolved={};clocks={};summary=Counter()
    for k,(p,h) in cases.items():
        v=d['items'][k]
        state=inspect(k,p,v)
        matrix[state]+=1
        summary['listed']+=len(v['listed'])
        summary.update(v['extra_roles'])
        if state=='COUNT_REVIEW':
            unresolved[k]=[v['declared'],v['container'],len(v['listed'])]
        if not v['json_clock_agrees'] or not v['header_agrees']:
            clocks[k]=[v['stamp'],h['received_new_york'],v['header_agrees'],v['json_clock_agrees']]
    check(matrix==d['counts'] and sum(summary.values())==sum(v['container'] for v in d['items'].values()),'总数')
    out=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,source=sha(REPORT),
        states=dict(matrix),counts=dict(summary),unresolved=unresolved,clocks=clocks,eligible=False,corrected=0)
    PROOF.parent.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,out),matrix,summary,clocks,flush=True)
    check(read(PROOF)==out,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
