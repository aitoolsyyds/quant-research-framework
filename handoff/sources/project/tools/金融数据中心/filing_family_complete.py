"""Combine separately sourced filings by accession and independently verify each version trajectory."""
from decimal import Decimal
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,check,sha,guard,read,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import save_new
from filing_amendment_timeline import SCOPE,FS,LEDGER,inspect,valued,classify,POLICY as BASE
from filing_amendment_coverage import OUT as PREVIOUS,FIRST
from filing_family_zip_check import REPORT as ZIP,K
SCRIPT=Path(__file__)
OUT=WORK/'完整版本时序逐件复查'/sha(SCRIPT)[:16]
BASELINE=PREVIOUS/'覆盖-659-ab4217bd879b14d3.json'
REPORT=OUT/'全部时序.json'
POLICY=dict(BASE,范围='全部 660 份，其中 659 份直接文本，一份 SEC 官方完整压缩包。',判断规则='先按原件来源及申报号双向对账，另按申报头和两个解析器核实各时点的事实。直接值和中间版本缺口单列，ZIP 不计直连成功。',完成条件='所有 758 处归档记录和 308 组版本有明确状态，历史用途继续隔离。')
def run():
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=read(SCOPE);prior=read(BASELINE);z=read(ZIP);first=read(FIRST)
    check(sha(BASELINE)=='ab56d1ad0f7649992bcad403fb64d1c898c923920c5d59c55bd1c72d794c5c60'
         and sha(ZIP)=='df567232ca6c2708b0342f2d88acdf5fea65f60d4a05fbccdf40ab6565084b7f'
         and sha(Path(z['archive']))==z['digest'] and prior['missing']==[K] and sha(SCOPE)==prior['binding']==z['scope']
         and sha(FS)==cfg['facts'] and sha(PLAN)==cfg['plan'] and sha(LEDGER)==first['ledger'] and sha(FIRST)==prior['first'],'上游')
    inputs=defaultdict(list);uses=defaultdict(list);rows=read(FS)['rows']
    for r in rows:
        for u in cfg['groups'][r['acc']]:inputs[u].append(r)
    for d in read(LEDGER)['details']:
        for ev in d['events']:uses[ev['rid']].append([*d['key'],ev['timing']])
    check(set(inputs)==set(cfg['tasks'])==set(prior['files'])|{K},'文件缺漏')
    hashes={};values={};states=Counter();flags=Counter()
    for k,t in cfg['tasks'].items():
        if k==K:a=z['independent'];ref=z['ref']
        else:
            p=PREVIOUS/(k+'.json');check(sha(p)==prior['files'][k],'初查回执')
            a=read(p);ref=a['ref']
        f=Path(ref['path']);target=OUT/(k+'.json')
        check(sha(f)==ref['digest'] and sha(f.with_suffix('.txt.json'))==ref['source'],'报送')
        if not target.exists():
            data=inspect(t,ref,inputs[k]);data.pop('risks',None)
            save_new(target,dict(program=sha(SCRIPT),scope=sha(SCOPE),mode='ZIP_LF' if k==K else 'DIRECT',**data))
        d=read(target)
        check(d['program']==sha(SCRIPT) and d['scope']==sha(SCOPE) and d['receipt']==ref and d['state']==a['state']
             and d['header']['checks']==a['checks'] and d.get('instance')==a.get('instance'),'原件状态 '+k)
        results={x['rid']:x for x in d['results']}
        check(len(results)==len(d['results'])==len(a['values']),'数量')
        for r in inputs[k]:
            rid=r['rid'];x=valued(results.get(rid));entry=a['values'].get(str(rid))
            check((entry is None)==(d['state']!='READ'),'语境遗漏')
            if entry is not None:
                check((None if entry['amount'] is None else Decimal(entry['amount']))==x,'金额 '+k)
                check([(h[0],h[1],h[2]) for h in entry['hits']]==[(h[0],h[2],h[-1]) for h in results[rid]['hits']],'位置 '+k)
            values[k,rid]=x
        hashes[k]=sha(target);states[d['state']]+=1;flags.update(n for n,v in d['header']['checks'].items() if not v)
    series=[];counts=Counter();coverage=Counter()
    for v in rows:
        rid=v['rid'];chain=cfg['groups'][v['acc']];i=chain.index(v['acc']);j=chain.index(v['revised'])
        stamps=[cfg['tasks'][k]['acceptanceDateTime'] for k in chain]
        x=[values[k,rid] for k in chain]
        check(stamps==sorted(stamps) and i<j and stamps[i]==v['raw_time'] and stamps[j]==v['stamp'] and x[j]==Decimal(v['candidate']),'时序')
        state=classify(x[i],x[j],x[j-1],x[j+1:])
        if x[i] is not None and x[i]!=Decimal(v['raw_value']):state='BASE_CONFLICT'
        coverage['UNRESOLVED_ENDPOINT' if x[i] is None else 'OBSERVED_WITH_GAP' if None in x else 'FULL_TRACE']+=1
        counts[state]+=1
        series.append(dict(rid=rid,chain=chain,stamps=stamps,start=i,target=j,values=[None if a is None else str(a) for a in x],
            state=state,risk=v['clock_risk'] or len(set(stamps))!=len(stamps),usage=uses[rid],eligible=False))
    check([x for x in series if set(x['chain'])<=first['files'].keys()]==first['series'] and len(series)==758
        and len(hashes)==660 and len({tuple(x['chain']) for x in series})==308,'首批、全量')
    doc=dict(program=sha(SCRIPT),scope=sha(SCOPE),policy=POLICY,baseline=sha(BASELINE),archive=sha(ZIP),version=RULE,snapshot=V,plan=sha(PLAN),
        files=hashes,states=dict(states),issues=dict(flags),series=series,counts=dict(counts),coverage=dict(coverage),direct=659,zip=1,eligible=False,applied=0)
    print(save_new(REPORT,doc),states,coverage,counts,flags);check(read(REPORT)==doc,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
