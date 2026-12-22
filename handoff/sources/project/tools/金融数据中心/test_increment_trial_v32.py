"""Adversarial 07T replay, perturbations stay in memory. No trial board writes."""
from pathlib import Path
from unittest.mock import patch
import increment_trial_v32 as inc
from center import M,sha,read,check,write,external_output_lock
from normalize import connect
from trial_v32 import data,task_check,record
from trial_risk_v32 import frame
from verify_increment_trial_v32 import ROOT,PROOF


def reject(action):
    try:
        action()
    except (KeyError,ValueError):
        return
    raise AssertionError('unexpected acceptance')


def test():
    task_check()
    check(sha(PROOF)=='e606004b4f9903084313517d73373026f9c8971d8837541ab415ee2ea84be81b','receipt')
    doc=read(PROOF)
    check(all(sha(ROOT/n)==h for n,h in doc['files'].items()) and
          all(sha(Path(__file__).with_name(n))==h for n,h in doc['code'].items()),'code or state')
    cache=read(ROOT/'风险检查点.json')
    with patch.object(inc,'seed',side_effect=AssertionError('cold history read')):
        inc.run(True)
    reject(lambda:inc.restore({},{}))
    pins={}
    folder,info,_,pool=frame('short',pins)
    with connect() as db:
        meta,_,_,new,actions,reports=data('short',db,pins)
    days=info['days']
    d=days[0]
    trend=info['boards']['roc10_trend']['top']
    t=trend[0]
    old=cache['baseline']
    def compare(bars,quotes=new):
        alternate={**old,t:bars}
        return inc.compare_scores(info,pool,quotes,alternate,meta,actions,reports,folder,doc['overlap'])[2]
    # Counterfactual prior: a much higher starting price makes the current leader bottom-ranked.
    prior={**old[t],d:['100000000','100',d,'99999999','100000001','100000000']}
    result=compare(prior)
    for branch in result['boards'].values():
        check(branch['top20_delta']==1 and branch['full_order_matches'],'top20 swap')
    missing={k:v for k,v in old[t].items() if k!=d}
    zero={**old[t],d:list(old[t][d])}
    zero[d][1]='0'
    for before in (missing,zero):
        test_result=compare(before)
        check(test_result['boards']['roc10_trend']['top20_delta']==1 and
              test_result['recalculated']==doc['roc']['recalculated']+1,'missing or zero')
    dirty={**new,t:{**new[t],d:list(new[t][d])}}
    dirty[t][d][2]='2099-01-01'
    reject(lambda:compare(old[t],dirty))
    name=next(iter(cache['risk']))
    state=cache['risk'][name]
    base={**new[name],**state['bars']}
    def update(bars,window=days):
        return inc.update_risk(window,bars,state,doc['cutoff'][:10])
    pct,n=update(base)
    check(n==9,'cache prefix')
    volume={**base,d:list(base[d])}
    volume[d][1]='25'
    check(update(volume)==(pct,n),'volume-only risk')
    revised={**base,d:list(base[d])}
    revised[d][4]='1000000'
    check(update(revised)[1]==0 and update(revised)[0]!=pct,'dirty suffix')
    reject(lambda:update(base,days+[days[-1]]))
    reject(lambda:update({k:v for k,v in base.items() if k!=d}))
    late={**base,d:list(base[d])}
    late[d][2]='2099-01-01'
    reject(lambda:update(late))
    check(all(sha(ROOT/n)==h for n,h in doc['files'].items()),'prior mutation')
    out=dict(parent=sha(PROOF),code=sha(Path(__file__)),grade='C',formal=False,
             scope='合成扰动仅在内存，固定真实新榜和两天新增交易，改变旧版起点。未获得新一期收件。',
             counterfactual_changes={k:v['top20_delta'] for k,v in result['boards'].items()},
             checks=['resume_skips_seed','reject_wrong_code','reverse_top20','missing_endpoint','zero_endpoint',
                     'late_quote','unchanged_prefix','volume_only','hlc_replay','duplicate_day','missing_day',
                     'late_cached_bar','unchanged_files'])
    dest=ROOT/('反例-'+out['code'][:12]+'.json')
    if not dest.exists():
        write(dest,out)
    check(read(dest)==out,'receipt')
    record('03',dest)
    print(dest,sha(dest),out)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        test()

