"""Audit original versus generated attachment counts for every cross-period submission."""
import argparse,hashlib,re
from collections import Counter
from pathlib import Path
from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_family_envelope import PROOF as FAMILY,classify,POLICY as BASE
from filing_cross_dates import OUT as DATES,SCRIPT as DATE_CODE,SCOPE,PRIOR,DOCS
SCRIPT=Path(__file__)
OUT=WORK/'跨期间申报封装核验'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='复核历史引用对应全部 1101 件申报中的附件清单，区分 SEC 附加件与不明数量差异。',完成条件='提交原件每个附件均有名称、序号、类型及内容摘要。与已经核过的申报双向复查。未取得的申报不得通过，单独保留计数不符、序号断开与日期冲突。')
def manifest(k,t,ref):
    f=Path(ref['path']);raw=f.read_bytes()
    check(hashlib.sha256(raw).hexdigest()==ref['digest'] and sha(f.with_suffix('.txt.json'))==ref['source'] and len(raw)==t['size'],'来源')
    header, *segments=raw.split(b'<DOCUMENT>')
    count=int(re.search(rb'PUBLIC DOCUMENT COUNT:\s*(\d+)',header)[1])
    check(raw.count(b'</DOCUMENT>')==len(segments) and k.encode() in header,'封装')
    fields=[];seqs=[];table=[];types=Counter()
    for i,chunk in enumerate(segments):
        head,mark,data=chunk.partition(b'<TEXT>');body,end,_=data.partition(b'</TEXT>')
        check(mark and end and head[:1] in (b'\n',b'\r') and head.count(b'<FILENAME>')==1,'附件边界')
        meta={x[1:x.index(b'>')]:x[x.index(b'>')+1:].strip().decode() for x in head.splitlines() if x.startswith(b'<') and b'>' in x}
        n=int(meta[b'SEQUENCE']);kind=meta[b'TYPE'];name=meta[b'FILENAME'];idea=meta.get(b'DESCRIPTION','').startswith('IDEA:')
        seqs.append(n);fields.append((name,idea,kind))
        table.append([n,kind,name,idea,hashlib.sha256(body).hexdigest()])
        if i>=count:types[kind]+=1
    check(len(seqs)==len(set(seqs)) and min(seqs)>0 and len(fields)==len(set(x[0] for x in fields)),'重复序号或名称')
    state=classify(count,fields)
    return dict(filing=k,program=sha(SCRIPT),declared=count,actual=len(fields),receipt=ref,state=state,extra=dict(types),
        absent_sequences=sorted(set(range(1,max(seqs)+1))-set(seqs)),entries=table,eligible=False)
def run(name):
    check(re.fullmatch(r'期末复验-\d+-[0-9a-f]{16}\.json',name) is not None,'回执名')
    p=DATES/name;q=PRIOR/name.replace('期末复验','时点复验');doc=read(p);time=read(q);cfg=read(SCOPE);old=read(FAMILY)
    source=DOCS/time['file'];final=read(source)
    check(sha(FAMILY)=='669f2a1ec50660f8bb625e3fcb0c856d76cee5ad7938ea85d3d35ed9eac3fed2'
        and doc['program']==sha(DATE_CODE) and sha(PLAN)==doc['plan'] and doc['source']==sha(SCOPE) and doc['timeline']==sha(q)
        and time['documents']==sha(source) and doc['files'].keys()==final['files'].keys() and set(doc['pending'])==cfg['tasks'].keys()-doc['files'].keys(),'绑定')
    guard(OUT,4<<30);OUT.mkdir(exist_ok=True,parents=True)
    files={};states=Counter();issues=[];prior=0;added=Counter();gap=0;prior_changed=Counter()
    for k,h in doc['files'].items():
        a=DATES/(k+'.json');check(sha(a)==h,'日期回执')
        v=read(a);dest=OUT/a.name
        if not dest.exists():save_new(dest,manifest(k,cfg['tasks'][k],v['receipt']))
        d=read(dest);check(d['program']==sha(SCRIPT) and d['receipt']==v['receipt'] and d['filing']==k and
            (d['actual'],d['declared'],not d['absent_sequences'])==(v['actual'],v['declared'],v['consecutive']),'独立计数 '+k)
        if k in old['documents']:
            prior+=1;y=old['documents'][k]
            check(all(d[x]==y[x] for x in ('declared','actual','absent_sequences','state')),'先前判断 '+k)
        if d['state']=='REVIEW':issues.append(k)
        if d['state']=='IDEA_EXTRA':added.update(d['extra'])
        states[d['state']]+=1;files[k]=sha(dest);gap+=bool(d['absent_sequences'])
        if len(files)%250==0:print(len(files),flush=True)
    for i in time['risks']:
        k=cfg['events'][i]['acc']
        prior_changed[read(OUT/(k+'.json'))['state'] if k in files else 'PENDING']+=1
    check(sum(states.values())+len(doc['pending'])==1101 and sum(prior_changed.values())==192,'范围')
    result=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,source=sha(SCOPE),dates=sha(p),
       family=sha(FAMILY),files=files,counts=dict(states),changed=dict(prior_changed),extra=dict(added),review=issues,sequence_gaps=gap,
       pending=doc['pending'],prior=prior,eligible=False,applied=0)
    dest=OUT/name.replace('期末复验','封装复验')
    print(dest.name,save_new(dest,result),states,prior,issues,added,gap,prior_changed,flush=True);check(read(dest)==result,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--report',required=True)
    with external_output_lock(M/'中心.lock'):run(p.parse_args().report)
