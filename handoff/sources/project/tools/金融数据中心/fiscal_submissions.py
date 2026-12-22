"""Retrieve complete EDGAR submissions where the first document lacks a comparable asset fact."""
import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import time
from urllib.error import URLError
from urllib.request import Request,urlopen
from center import M,V,guard,read,check,sha,now,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from fiscal_xml_recheck import OUT as X, POLICY as PRIOR
from fiscal_documents import OUT as DOC, RAW, tasks,validate

SCRIPT=Path(__file__)
OUT=WORK/'完整申报与附件'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='取得主文件未能给出总资产标签的全部申报原件，核对提交时刻、证券主体与附件。',
    范围='按行内第二次独立提取中的全部缺口逐件登记，按报告期、主体、申报号和主文件名绑定。',
    业务边界='申报主体可能是前身或并表公司。报告期、申报日和文件名一致仍不能证明证券连续或发布可用。',
    输入='首次主文档及两路行内核查、SEC 原始 SGML、旧试算实际分母。',
    输出='逐份受理时间、文件清单、主文档对照、各附件字节及哈希，保留单份原件。',
    判断规则='核实头字段和登记资料，逐文件校验边界及编号并回读。无独立标签不视为资产为零。',
    独立验收='复核头和所有文件的起止及摘要，比较与先前独立取得的首文档。原件与独立来源仍应区分。',
    失败恢复='仅明确指定取件数后联网。已取件零请求复核，限流立即停，未完成及原始差异先核对再恢复。',
    完成条件='每个申报有完整原件或未取原因。单件缺口不缩减范围，附件齐备仅证明文件取得。')
BASE='https://www.sec.gov/Archives/edgar/data/'

def scope():
    p=X/'逐件复查.json'
    rule=X/'规则.json'
    cfg=tasks()
    prior=read(p)
    ref=read(rule)
    check(prior['rule']==sha(rule) and ref['script']==sha(SCRIPT.with_name('fiscal_xml_recheck.py')) and
          sha(Path(ref['index']))==ref['hash'] and cfg==read(DOC/'范围.json') and
          set(prior['details'])==set(cfg['jobs']),'source set')
    targets={}
    for k,row in prior['details'].items():
        if row['status']!='INSUFFICIENT':
            continue
        j=cfg['jobs'][k]
        f=DOC/'逐件'/(k+'.json')
        check(read(f)['original']==validate(j) and row['sha256']==read(f)['original']['sha256'] and
              row['months']==j['months'] and k==j['accession'],'source record')
        rel=str(Path(j['relative']).parent/(k+'.txt'))
        check(re.fullmatch(r'\d+/\d{18}/\d{10}-\d{2}-\d{6}\.txt',rel),'SEC path')
        targets[k]=dict(relative=rel,primary=sha(f))
    check(len(targets)==prior['counts']['INSUFFICIENT'] and
          sum(len(cfg['jobs'][k]['months']) for k in targets)==prior['months']['INSUFFICIENT'],'scope')
    return dict(policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),
                screening=sha(p),documents=sha(DOC/'范围.json'),targets=targets)

def split(raw):
    markers=list(re.finditer(br'(?m)^<DOCUMENT>\r?\n',raw))
    ends=list(re.finditer(br'(?m)^</DOCUMENT>\s*$',raw))
    check(len(markers)==len(ends)>0 and raw.rstrip().endswith(b'</SEC-DOCUMENT>'),'envelope')
    ids=set()
    for m,e in zip(markers,ends):
        part=raw[m.end():e.start()]
        pre,op,body=part.partition(b'<TEXT>')
        check(op and body.rstrip().endswith(b'</TEXT>') and m.end()<e.start(),'document')
        info={}
        for label in ('TYPE','SEQUENCE','FILENAME'):
            v=re.findall(rb'(?m)^<'+label.encode()+br'>([^\r\n]+)',pre)
            check(len(v)==1,'document metadata '+label)
            info[label.lower()]=v[0].strip().decode('ascii')
        number=int(info['sequence'])
        check(number>0 and number not in ids,'sequence')
        ids.add(number)
        start=m.end()+len(pre)+len(op)
        stop=start+body.rindex(b'</TEXT>')
        data=raw[start:stop]
        yield dict(**info,start=start,end=stop,sha256=hashlib.sha256(data).hexdigest()),data

def parse(raw,job):
    head,sep,_=raw.partition(b'</SEC-HEADER>')
    check(sep and b'<SEC-HEADER>' in head,'SEC header')
    def field(label):
        return [v.strip().decode('ascii') for v in re.findall(rb'(?m)^\s*'+label.encode()+br':[ \t]*([^\r\n]+)',head)]
    check(field('ACCESSION NUMBER')==[job['accession']] and job['cik'] in field('CENTRAL INDEX KEY'),'accession or issuer')
    stamps=re.findall(br'(?m)^<ACCEPTANCE-DATETIME>([^\r\n]+)',head)
    check(len(stamps)==1 and re.fullmatch(rb'[0-9]{14}',stamps[0]),'clock')
    stamp=datetime.strptime(stamps[0].decode(),'%Y%m%d%H%M%S').isoformat()
    items=[]
    main=[]
    for info,data in split(raw):
        items.append(info)
        if info['filename']==job['document'] and info['type']==job['form']:
            main.append(data)
    check(len(main)==1,'primary')
    single=Path(read(DOC/'逐件'/(job['accession']+'.json'))['original']['source']).read_bytes()
    def clean(value):
        return value.replace(b'\r\n',b'\n').strip()
    status=[]
    if clean(single)!=clean(main[0]):
        status.append('PRIMARY_BYTES')
    for label,value in [('CONFORMED SUBMISSION TYPE',job['form']),('FILED AS OF DATE',job['date'].replace('-','')),
                       ('CONFORMED PERIOD OF REPORT',job['reportperiod'].replace('-','')),('PUBLIC DOCUMENT COUNT',str(len(items)))]:
        if field(label)!=[value]:
            status.append(label)
    return dict(acceptance_ny=stamp,period=field('CONFORMED PERIOD OF REPORT'),filed=field('FILED AS OF DATE'),
          issuers=field('CENTRAL INDEX KEY'),declared=field('PUBLIC DOCUMENT COUNT'),review=status,files=items)

def download(rel,job):
    path=RAW/rel
    path.parent.mkdir(parents=True,exist_ok=True)
    meta=path.with_suffix('.txt.json')
    part=path.with_suffix('.txt.part')
    check(not path.exists() and not meta.exists() and not part.exists(),'unfinished file')
    time.sleep(1.4)
    url=BASE+rel
    with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=65) as response:
        check(response.status==200 and response.geturl()==url,'unexpected response')
        raw=response.read(192<<20)
        check(2000<len(raw)<192<<20 and (not response.headers.get('Content-Length') or
             len(raw)==int(response.headers['Content-Length'])),'unexpected size')
    check(b'Request Rate Threshold' not in raw[:4096] and b'Undeclared Automated Tool' not in raw[:4096] and
         b'<SEC-DOCUMENT>' in raw[:512] and raw.rstrip().endswith(b'</SEC-DOCUMENT>') and
         job['accession'].encode() in raw[:1000],'not a submission')
    guard(path,4<<30)
    with part.open('xb') as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    check(sha(part)==hashlib.sha256(raw).hexdigest(),'write')
    save_new(meta,dict(url=url,at=now(),sha256=sha(part),bytes=len(raw)))
    part.rename(path)

def verify(path,job):
    meta=path.with_suffix('.txt.json')
    obj=read(meta)
    check(obj['url']==BASE+str(path.relative_to(RAW)) and obj['bytes']==path.stat().st_size and
          obj['sha256']==sha(path),'submission hash')
    return dict(path=str(path),file=obj['sha256'],meta=sha(meta),**parse(path.read_bytes(),job))

def run(limit):
    guard(OUT,6<<30)
    folder=OUT/'逐件'
    folder.mkdir(parents=True,exist_ok=True)
    cfg=scope()
    key=save_new(OUT/'范围.json',cfg)
    jobs=read(DOC/'范围.json')['jobs']
    proofs={}
    cnt=Counter()
    calls=errors=0
    for acc,row in cfg['targets'].items():
        receipt=folder/(acc+'.json')
        path=RAW/row['relative']
        if not path.exists():
            check(not receipt.exists(),'missing submission')
            if calls>=limit:
                continue
            guard(path,6<<30)
            calls+=1
            try:
                download(row['relative'],jobs[acc])
            except (URLError,ConnectionError,TimeoutError) as err:
                code=getattr(err,'code',None)
                retry=getattr(err,'headers',{}).get('Retry-After')
                save_new(OUT/(acc+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),rule=key,acc=acc,
                      error=type(err).__name__,http=code,retry=retry))
                errors+=1
                if code in (401,403,429) or retry or errors>=3:
                    raise
                continue
        check(sha(SCRIPT)==cfg['program'],'program changed')
        record=verify(path,jobs[acc])
        proofs[acc]=save_new(receipt,dict(rule=key,accession=acc,source=record,eligible=False))
        cnt.update(info['type'] for info in record['files'])
        cnt['REVIEW']+=bool(record['review'])
        cnt['months']+=len(jobs[acc]['months'])
    tag=hashlib.sha256(json.dumps(proofs,sort_keys=True).encode()).hexdigest()[:16]
    remaining=sorted(set(cfg['targets'])-set(proofs))
    print(save_new(OUT/('附件覆盖-'+tag+'.json'),dict(rule=key,records=proofs,counts=dict(cnt),waiting=remaining,
               eligible=False)),len(proofs),len(remaining),dict(cnt.most_common(10)),cnt['REVIEW'],calls,errors)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'分母完整申报.lock'),external_output_lock(M/'早期申报原件.lock'):
        run(p.parse_args().fetch_limit)
