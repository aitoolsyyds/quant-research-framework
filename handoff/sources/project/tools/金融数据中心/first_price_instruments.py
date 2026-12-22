"""Read the SEC registration tables for the remaining exact-code observations, without merging share classes."""
from pathlib import Path
from collections import Counter,defaultdict
import subprocess
from center import M,V,read,sha,check,guard,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from first_price_remaining import OUT as FILES,POLICY as BASE,scope,verify,target
from first_price_basis import REPORT as QUOTES
from first_price_basis_check import PROOF
from symbol_documents import parse
import re
from first_price_disclosure_check import clean
def cover(raw,s):
    tables=[]
    for idx,table in enumerate(re.findall(rb'(?is)<table\b.*?</table>',raw)):
        if b'nasdaq' not in table.lower() or s.encode() not in table:continue
        lines=[]
        for rn,row in enumerate(re.findall(rb'(?is)<tr\b.*?</tr>',table)):
            cells=[clean(x) for x in re.findall(rb'(?is)<t[dh]\b.*?</t[dh]>',row)]
            cells=[x for x in cells if x]
            if len(cells)==3 and 'nasdaq' in cells[2].lower():
                lines.append(dict(line=rn,title=cells[0],symbol=cells[1],market=cells[2]))
        if any(x['symbol']==s for x in lines):tables.append(dict(number=idx,lines=lines))
    return tables

SCRIPT=Path(__file__)
OUT=WORK/'首价证券类别原件核对'/sha(SCRIPT)[:16]
REPORT=OUT/'原件与类别.json'
POLICY=dict(BASE,目标='核实同一个申报主体下的单位证券、普通股与权证以及同码的不同申报主体。',
    判断规则='仅读申报主文件同一张表内的证券名称、代码、市场三列。以独立列示确认不同工具，绝不按代码尾字母推断。另查明确的开市陈述，生效预告、发行价和同码证券价格不作当日收盘依据。',
    独立验收='复读压缩包、批准函、申报时间与原附件，用独立解析复核每条证券表，分开核算无对应申报、无对应行与同表明确列出。')
def certificate(f):
    text=' '.join(subprocess.check_output(['/opt/homebrew/bin/pdftotext','-layout',str(f),'-'],text=True).split())
    check('The Nasdaq Stock Market' in text and 'approved by the Exchange' in text,'批准函')
    name,=re.findall(r'received from (.*?) \(the "Registrant"\)',text)
    desc,=re.findall(r'for the registration of the following securit(?:y\(ies\)|y|ies):? (.*?) We further',text)
    return dict(name=name,security=desc)
def separate(tbl,s):
    titles=[r['title'] for r in tbl['lines'] if r['symbol']==s]
    others=[r['symbol'] for r in tbl['lines'] if r['symbol']!=s and re.search(r'\b(common|ordinary)\b',r['title'],re.I)
        and not re.match(r'(?i)(?:redeemable )?warrant',r['title'])]
    return bool(len(titles)==1 and re.search(r'\bUnits\b',titles[0],re.I) and others)

EVENTS={
  'NUZE':('000147','2','common stock began trading on the NASDAQ Capital Market','June 19, 2020','day'),
  'ATIF':('023694','2','ordinary shares commenced trading on the Nasdaq Capital Market today','May 3, 2019','day'),
  'PDLB':('002699','2','will begin trading on the Nasdaq Global Market under the same trading symbol','January 28, 2022','first'),
  'IAC':('080672','1','began trading under the symbol','July 1, 2020','first'),
  'RCRT':('007650','1','began trading there on June 30, 2021','June 30, 2021','earlier'),
  'MLACU':('017794','10','commenced trading under the ticker symbol','July 15, 2020','earlier'),
}
def event(x,keys,pages):
    from datetime import datetime
    s=x['symbol']
    if s not in EVENTS:return None
    suffix,seq,anchor,calendar,label=EVENTS[s]
    k,=[a for a in keys if a.endswith(suffix)]
    body=pages[k][seq]
    p=body.index(anchor)
    excerpt=body[max(0,p-360):p+300]
    check(calendar in excerpt and s in excerpt and 'nasdaq' in excerpt.lower() and body.count(anchor)==1,'原文 '+s)
    day=datetime.strptime(calendar,'%B %d, %Y').date().isoformat()
    check(day<x['day'] if label=='earlier' else day==x[label],'日期')
    return dict(key=k,seq=seq,anchor=anchor,calendar=calendar,date=day,relation=label,position=p,forecast=anchor.startswith("will "))

def run():
    guard(OUT,3<<30)
    check(sha(PROOF)=='3ba87769e60164099507f2bca5c2d8fa094b535f3e110140f0d8766bf5227062' and sha(QUOTES)==read(PROOF)['source'],'原价')
    tasks,cfg=scope()
    bound=FILES/'原件范围.json'
    check(cfg==read(bound),'范围')
    groups=cfg['tasks']
    refs={}
    for kind in ('CERT','EVENT'):
        part=read(FILES/(kind+'.json'))
        check(part['binding']==sha(bound) and part['docs'].keys()=={k for k in groups if (tasks[k]['form']=='CERT')==(kind=='CERT')},'原件范围')
        refs.update(part['docs'])
    obs={x['id']:x for x in read(QUOTES)['rows'] if x['id'] in cfg['ids']}
    check(len(obs)==74 and all(x['group'] in ('solo','prior') for x in obs.values()),'案例')
    headers={};certs={};pages={};tables=defaultdict(list)
    for k,ids in groups.items():
        row=tasks[k]
        f,url=target(row)
        check(refs[k]==verify(f,url,row) and all(row['cik']==obs[n]['cik'] for n in ids),'主体与归档')
        if row['form']=='CERT':
            certs[k]=certificate(f)
            continue
        info,docs=parse(row,refs[k])
        headers[k]=info
        pages[k]=docs
        check(info['primary']==['1'] and info['docs']['1']['position']==1,'主件')
        raw=f.read_bytes().split(b'<DOCUMENT>',2)[1]
        for n in ids:
            s=obs[n]['symbol']
            for t in cover(raw,s):
                tables[n].append(dict(key=k,table=t,separate=separate(t,s)))
    cases=[]
    for n,x in obs.items():
        files=[k for k,v in groups.items() if n in v]
        bad=[k for k in files if k in headers and not all(headers[k]['checks'].values())]
        forms=[k for k in files if k in headers]
        cert=[k for k in files if k in certs]
        matches=tables[n]
        result=('SEPARATE_LINES' if any(a['separate'] and a['key'] not in bad for a in matches) else
            'COVER_MATCH' if matches else 'NO_MATCH' if forms else 'NO_REPORT')
        cases.append(dict(id=n,symbol=x['symbol'],group=x['group'],reports=forms,certificates=cert,
            tables=matches,problems=bad,finding=result,event=event(x,files,pages),eligible=False))
    counts={g:dict(Counter(x['finding'] for x in cases if x['group']==g)) for g in ['prior','solo']}
    result=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),
        sources={str(p):sha(p) for p in [QUOTES,PROOF,bound,FILES/'CERT.json',FILES/'EVENT.json']},
        headers=headers,certificates=certs,cases=cases,counts=counts,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,result),counts,len(certs),len(headers),sum(len(x['docs']) for x in headers.values()))
    print([k for k in headers if not all(headers[k]['checks'].values())])
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
