"""Reconcile declaration, listing, full package and the references needed by the prior tag comparison."""
from pathlib import Path
from collections import Counter,defaultdict
from center import M,V,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN
from evidence import save_new
from filing_revision_index import SCHEDULE,OUT as DIR,MASTER,PROOF as PRIOR,POLICY as BASE
from filing_revision_amounts import OUT as AMT
from filing_directory_check import inspect,PROOF as EARLIER,SCRIPT as VERIFIER
SCRIPT=Path(__file__)
OUT=WORK/'全组原件封装计数独立复核'/sha(SCRIPT)[:16]
RESULT=OUT/'核对.json'
INPUT=DIR/'目录-153.json'
POLICY=dict(BASE,判断规则='按 HTML 表格和 SGML 文件块二次独立定位。分别校验可见目录覆盖、实际使用标签所在实例、主件、报表依赖及额外文件。计数相同只代表对应范围。未解释的计数差不得消除。',
 输出='153 份逐件明细和统计，分别登记目录、时钟、额外文件、申报头差异和受影响历史引用。旧 208 份只作对照，不混入本组。')
def run():
    guard(OUT,4<<30)
    cfg=read(SCHEDULE);d=read(INPUT);src=read(MASTER);prev=read(EARLIER)
    annual=AMT/'累计-421.json'
    check(sha(annual)=='5d752af7adcd3fe17a6fa3ef998c65ec76ccfc57ade19125117b9313798d4d59' and
      sha(PRIOR)==cfg['source']==read(annual)['source'] and read(PRIOR)['source']==sha(MASTER) and
      d['source']==sha(SCHEDULE) and not d['pending'] and len(cfg['tasks'])==153 and
      set(d['files'])==set(cfg['tasks']) and sha(EARLIER)=='69636bb6f4c9d1d4580662d9806ab3808fef3821029cc03e6ff222532a462635'
      and sum(prev['states'].values())==208,'范围')
    stats=Counter();clocks=[];undecided={};rows={};tally=Counter();affected=defaultdict(set);cases=Counter()
    for k,h in src['files'].items():
        f=MASTER.with_name(k+'.json')
        check(sha(f)==h,'摘要')
        x=read(f)['detail']
        check(('documents' in x['flags'])==(k in d['files']),'声明例外')
        if k not in d['files']:continue
        p=Path(cfg['tasks'][k]);v=d['files'][k]
        state=inspect(k,p,v)
        principal=x['header']['primary'][0];instance=x['instance']
        check(principal in v['listed'] and instance in v['listed'] and
           v['listed'][principal][1]==x['header']['form'] and
           v['raw']==read(f)['ref']['digest'] and set(v['listed']).isdisjoint(v['extra']) and
           len(v['listed'])+len(v['extra'])==v['container'],'实际引用 '+k)
        if not v['header_agrees'] or not v['json_clock_agrees']:clocks.append(k)
        stats[state]+=1;tally['listed']+=len(v['listed']);tally.update(v['extra_roles'])
        rows[k]=dict(state=state,main=v['listed'][principal],instance=v['listed'][instance],
           declared=v['declared'],container=v['container'],listed=len(v['listed']),extra=len(v['extra']))
        if state=='COUNT_REVIEW':
            undecided[k]=v['declared']-v['container']
    check(stats==d['counts'] and sum(tally.values())==sum(v['container'] for v in rows.values()),'目录复核')
    for f in read(annual)['fields']:
        ids={v['accession'] for v in f['components'].values()}
        if ids&set(undecided):label='OPEN'
        elif ids&set(rows):label='LISTING'
        else:label='HEADER'
        cases[label]+=1
        affected[label].update(tuple(u) for u in f['uses'])
    check(sum(cases.values())==280 and len(set.union(*affected.values()))==1236,'适用范围')
    result=dict(program=sha(SCRIPT),verifier=sha(VERIFIER),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),
        source=sha(INPUT),controls=sha(annual),previous=sha(EARLIER),states=dict(stats),clocks=clocks,roles=dict(tally),
        open_counts=undecided,files=rows,fields=dict(cases),observations={k:[list(v) for v in sorted(t)] for k,t in affected.items()},
        eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(RESULT,result),stats,tally,cases,len(clocks),Counter(undecided.values()),{k:len(v) for k,v in affected.items()})
    check(read(RESULT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
