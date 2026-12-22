"""Reconcile archived dependency priority and SEC headers independently, preserving all disagreements."""
from collections import Counter,defaultdict
from pathlib import Path
import argparse,re
from center import M,V,guard,read,sha,check,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_shift_sources import POLICY as BASE,SCOPE,FILES,accepted
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'财务期间申报头复核'/sha(SCRIPT)[:16]
REPORT=OUT/'试算引用.json'
FULL=OUT/'所有申报.json'
POLICY=dict(BASE,目标='单独重建实际试算引用优先级，核验原件、申报头、发行人、期末、申报日与接收时间、文件目录、正文入口。',
  判断规则='按原件索引核头部，不把同号并列申报人当作同一会计主体，报告期头部与报表需另核，修订申报不能自动回填。',
  独立验收='覆盖试算相关44件或全部176件，原件摘要与索引、申报包主体和表单冲突单列，原报告金额、期间、单位和可用时间仍待独立复核。')
def run(all_files):
    binding=sha(SCOPE)
    check(binding=='76a4575ce51a80578f25d7451bf60afdb3a3cfa2f7b97872c0ab237571248859','范围')
    cfg=read(SCOPE)
    ranks={'SAME_PERIOD':0,'WINDOW':1,'OTHER_BRANCH':2,'NO_VALUE':3}
    reasons=defaultdict(set)
    for k,sid,obs,seq,field,kind in cfg['uses']:
        if field=='assets':reasons[k].add(kind)
    check({k:min((ranks[r] for r in reasons.get(k,())),default=4) for k in cfg['tasks']}==cfg['rank']
          and len(reasons)==44 and len(cfg['tasks'])==176,'依赖')
    selected=sorted(cfg['tasks'] if all_files else reasons)
    dest=FULL if all_files else REPORT
    guard(dest,3<<30)
    entries=defaultdict(list)
    for row in cfg['fields']:entries[row['possible_id']].append(row)
    if all_files:
        complete=read(FILES)
        check(complete['binding']==binding and sorted(complete['files'])==selected,'清单')
    results={};flags=Counter();states=Counter()
    for k in selected:
        t=cfg['tasks'][k]
        f=accepted(t)
        if all_files:check(f==complete['files'][k],'回执')
        header,_=parse(t,f)
        with Path(f['path']).open('rb') as fp:
            buf=[]
            for line in fp:
                if b'<DOCUMENT>' in line:break
                buf.append(line)
        doc=b''.join(buf).decode('ascii','replace')
        ends=re.findall(r'^CONFORMED PERIOD OF REPORT:\s*(\d+)',doc,re.M)
        n=int(re.search(r'^PUBLIC DOCUMENT COUNT:\s*(\d+)',doc,re.M)[1])
        issuers=sorted({r['issuer'] for r in entries[k]})
        forms=sorted({r['form'] for r in entries[k]})
        meta=dict(period=ends==[t['reportDate'].replace('-','')],unique_issuer=set(header['issuers'])=={t['cik']},
          package_issuer=issuers==[t['cik']],package_issuer_in_header=set(issuers)<=set(header['issuers']),
          package_form=forms==[t['form']])
        issues=sorted(a for a,b in {**header['checks'],**meta}.items() if not b)
        flags.update(issues)
        assessment=Counter(a['assessment'] for a in entries[k])
        states.update(assessment)
        results[k]=dict(file=f,header=header,checks=meta,periods=ends,declared=n,pack_issuers=issuers,
           pack_forms=forms,flags=issues,reasons=sorted(reasons.get(k,())),assessment=dict(assessment))
    check(sum(states.values())==(994 if all_files else 270),'字段覆盖')
    if all_files:
        old=read(REPORT)
        check(old['scope']==binding and set(old['items'])==set(reasons) and
              all(results[k]==row for k,row in old['items'].items()),'首批漂移')
    result=dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,scope=binding,
        index=sha(FILES) if all_files else None,items=results,flags=dict(flags),assessments=dict(states),
        flagged=sum(bool(x['flags']) for x in results.values()),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(dest,result),len(results),flags,result['flagged'],states,flush=True)
    check(read(dest)==result,'读回')
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--all-files',action='store_true')
    args=p.parse_args()
    with external_output_lock(M/'中心.lock'):run(args.all_files)
