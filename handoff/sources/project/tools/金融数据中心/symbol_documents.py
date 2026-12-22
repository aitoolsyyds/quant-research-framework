"""Recover each SEC filing header, attachment index and evidence locations without asserting eligibility."""
from collections import Counter
from datetime import datetime
import re,hashlib
from pathlib import Path
from zoneinfo import ZoneInfo
from center import M,V,guard,read,sha,check,external_output_lock
from governance import RULE,PLAN,WORK
from symbol_filings import OUT as SOURCES,POLICY as BASE
from evidence import save_new
from review_amounts import clean
SCRIPT=Path(__file__)
OUT=WORK/'换码披露核对'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='按申报号重读换码候选的原始披露。区分索引证据、正文定位、申报、交易与法律生效。',
    输入='已验归档 SEC 索引、事件窗口、逐件带签名的历史正文及附件。按 SEC 原始头核时钟。',
    判断规则='检验头部、接收时钟、元数据与文档唯一性。不同 XML 展示样式路径只接受一致文件名。定位词仅作线索，否定句、拟议事项和其他类股不能作证。',
    独立验收='逐件核原始 SGML 与 SEC JSON 两种表示。摘要、正文所在文件、字符位置可重新定位，证据引用人工逐条选定。',
    完成条件='历史申报头、索引、附件数及全部窗口逐件对账。字节或时序冲突单列，不标记研究通过。')
def single(regex,txt):
    v=re.findall(regex,txt,re.M)
    check(len(v)==1,'SEC 格式 '+regex)
    return v[0].strip()
def parse(row,ref):
    f=Path(ref['path'])
    check(sha(f)==ref['digest'] and sha(f.with_suffix('.txt.json'))==ref['source'],'原件变化')
    data=f.read_bytes()
    first,*blocks=data.split(b'<DOCUMENT>')
    h=first.decode('ascii','replace')
    ids=re.findall(r'CENTRAL INDEX KEY:\s*(\d+)',h)
    acc=single(r'^ACCESSION NUMBER:\s*([0-9-]+)',h)
    stamp=single(r'^<ACCEPTANCE-DATETIME>(\d+)',h)
    filed=single(r'^FILED AS OF DATE:\s*(\d+)',h)
    kind=single(r'^CONFORMED SUBMISSION TYPE:\s*(.+)$',h)
    count=int(single(r'^PUBLIC DOCUMENT COUNT:\s*(\d+)',h))
    expected=datetime.fromisoformat(row['acceptanceDateTime']).astimezone(ZoneInfo('America/New_York')).strftime('%Y%m%d%H%M%S')
    state=dict(cik=row['cik'] in ids,accession=row['accessionNumber']==acc,form=kind==row['form'],documents=count==len(blocks),
               bytes=len(data)==row['size']==ref['bytes'],filed=filed==row['filingDate'].replace('-',''),timestamp=stamp==expected)
    files={}
    texts={}
    primary=[]
    for i,b in enumerate(blocks,1):
        header,mark,body=b.partition(b'<TEXT>')
        check(mark and b'</DOCUMENT>' in body,'附件结构 '+acc)
        s=header.decode('utf-8','replace')
        typ=single(r'^<TYPE>(.*)$',s)
        name=single(r'^<FILENAME>(.*)$',s)
        seq=single(r'^<SEQUENCE>(.*)$',s)
        check(seq not in files,'重复附件号')
        raw=body.partition(b'</TEXT>')[0]
        if name==Path(row['primaryDocument']).name and typ==kind:primary.append(seq)
        files[seq]=dict(position=i,name=name,kind=typ,body_sha256=hashlib.sha256(raw).hexdigest())
        if name.lower().endswith(('.txt','.htm','.html','.xml')) and not typ.startswith(('EX-101','EX-104')):
            texts[seq]=clean(raw.decode('utf-8','replace'))
    state['primary']=len(primary)==1
    return dict(issuers=ids,submission=acc,received_new_york=stamp,filed=filed,form=kind,checks=state,
            primary=primary,docs=files,eligible=False),texts

def locate(texts,a,b):
    rules={'PREVIOUS':r'(?<![A-Za-z0-9])'+re.escape(a)+r'(?![A-Za-z0-9])',
           'CURRENT':r'(?<![A-Za-z0-9])'+re.escape(b)+r'(?![A-Za-z0-9])',
           'ACTION':r'(?i)\b(?:reverse (?:stock|share) split|share consolidation|split.adjusted basis|will begin trading|commenced trading|suspend(?:ed|ing)? trading|notice of delisting|trading suspension|symbol change|ticker symbol|change of trading symbol)\b'}
    return {k:{seq:[m.start() for m in re.finditer(pattern,x)] for seq,x in texts.items() if re.search(pattern,x)} for k,pattern in rules.items()}
def run():
    guard(OUT)
    src=SOURCES/'原件清单.json'
    scope=SOURCES/'范围.json'
    cf=read(scope)
    files=read(src)
    check(files['binding']==sha(scope) and set(files['docs'])==set(cf['tasks']) and cf['plan']==sha(PLAN)
        and cf['program']==sha(SCRIPT.with_name('symbol_filings.py')),'申报范围')
    binding=dict(plan=sha(PLAN),snapshot=V,version=RULE,source=sha(src),scope=sha(scope),script=sha(SCRIPT),
                 policy=POLICY,extract=sha(SCRIPT.with_name('review_amounts.py')))
    checks={}
    texts={}
    missing=Counter()
    for k,row in cf['tasks'].items():
        try:checks[k],texts[k]=parse(row,files['docs'][k])
        except Exception:
            print('需核原件',k,flush=True)
            raise
        missing.update(t for t,ok in checks[k]['checks'].items() if not ok)
    hits={}
    for key,win in cf['windows'].items():
        a,b=win['issuer']['previous'],win['issuer']['current']
        hits[key]={k:locate(texts[k],a,b) for k in win['files']}
    check({k for w in hits.values() for k in w}==set(checks),'申报覆盖')
    OUT.mkdir(parents=True,exist_ok=True)
    p=OUT/'原文复核.json'
    refs={name:save_new(OUT/name,value) for name,value in [('规则.json',binding),('附件索引.json',checks),('正文线索.json',hits)]}
    totals=dict(events=len(hits),filings=len(checks),attachments=sum(len(r['docs']) for r in checks.values()),
                inspectable=sum(len(v) for v in texts.values()),exceptions=missing,
                partial_windows=sum(bool(w['missing_calendar_days']) for w in cf['windows'].values()))
    print(p,save_new(p,dict(refs=refs,totals=totals,eligible=False)),totals)
if __name__=='__main__':
    with external_output_lock(M/'换码原件核对.lock'):run()
