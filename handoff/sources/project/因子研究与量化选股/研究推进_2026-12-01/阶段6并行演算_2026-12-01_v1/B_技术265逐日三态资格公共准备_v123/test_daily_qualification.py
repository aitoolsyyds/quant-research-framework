"""Exercise the real D65/C86 source code over their existing ARTIFICIAL backend."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

from daily_qualification import (HERE,NUM,D65,consumer,original_rules,schedule,qualification_batches,
                                 price_bucket_states,load_frozen)

def main():
    pins=json.loads((NUM/'D_四锚点参考节点与资格供给_v63/scope/prepared_readset.json').read_bytes())['files_once']
    touched=[]
    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0]))
        if p.suffix in {'.parquet','.npz','.zip','.gz','.arrow'} or str(p).startswith('/D63-ARTIFICIAL-NEVER-OPEN'):
            touched.append(str(p))
            raise AssertionError('NO_MARKET_OR_ROSTER_BODY')
    sys.addaudithook(audit)
    rules=original_rules()
    c=consumer()
    sys.path.insert(0,str(D65))
    fixtures=load_frozen(D65,'test_artificial.py','846c5c8a9a5a92081f8668dfa7b19d8c624c1b0eab7cd67cab53af2226f5043b','_b123_d65_fixture')
    canon,payload,calendar,pins_for_rows,rows=fixtures.fixture()
    def grab(k):
        entry=pins[k]
        b=Path(entry['path']).read_bytes()
        assert len(b)==entry['bytes'] and sha256(b).hexdigest()==entry['sha256']
        return b
    backend=rules.bind_engine(grab('engine'),grab('predicate'),fixtures.CANON,canon,payload,calendar,pins_for_rows)
    nodes=list(schedule(rows,['2019-12-31','2020-01-02','2020-01-03']))
    q=rules.Qualification(backend,origin='ARTIFICIAL',source_pins=pins_for_rows,
                          trusted_nodes=[x['qualification_node'] for x in nodes])
    check=[]
    def verify(name,ok): assert ok,name;check.append(name)
    def reject(name,fn):
        try: fn()
        except ValueError: check.append(name)
        else: raise AssertionError(name)
    verify('next_close_plus_one_across_holiday',nodes[0]['decision_session']=='2020-01-02'
           and nodes[0]['score_at']=='2020-01-02T21:00:01+00:00')
    reject('not_a_real_XNAS_observation',lambda:list(schedule(rows,['2020-01-01'])))
    reject('duplicate_observation',lambda:list(schedule(rows,['2020-01-02']*2)))
    collected=[]
    for a,(axes,index) in qualification_batches(q,nodes):
        provider=c.PreparedRosterProvider(axes,index,[a['qualification_node']],rows,origin='ARTIFICIAL',
                     roster_locator='artificial_fixture#D66',index_locator='artificial_node_index')
        states=price_bucket_states(provider,a,[1,2,3])
        verify('partitioned_only_after_full_census_'+a['decision_session'],
            all(n%64==b for b,d in states.items() for keys in d.values() for n in keys)
            and sum(index['dates'][0]['counts'].values())==21052)
        verify('metadata_no_actual_time_claim_'+a['decision_session'],
            index['actual_available_at'] is index['actual_published_at'] is None and index['strict_known_at_proven'] is False)
        collected.append((axes,index,provider))
    ax0,idx0,p0=collected[0]
    ax1,idx1,p1=collected[1]
    p=lambda obj:obj[2]
    verify('paired_historical_transition_changes_eligibility_without_retroactive_membership',
           1 in p0.for_node(nodes[0]['qualification_node']).excluded
           and 1 in p1.for_node(nodes[1]['qualification_node']).eligible)
    verify('last_trade_inclusive_exit_and_missing_exchange_unknown',
           2 in p0.for_node(nodes[0]['qualification_node']).eligible
           and 2 in p1.for_node(nodes[1]['qualification_node']).excluded
           and 3 in p1.for_node(nodes[1]['qualification_node']).unknown)
    verify('paired_and_assumption_provenance_remains_distinguishable',
           int(ax1['venue_flags'][0,0])==11 and int(ax1['venue_basis'][0,0])==0
           and int(ax1['venue_flags'][0,1])==0 and int(ax1['venue_basis'][0,1])==1)
    verify('native_source_lines_continue_in_C86',p1.candidate_locator(nodes[1]['qualification_node'],1)['source_lines']['exchange_line']>0)
    reject('no_future_date_state_at_observation_close',lambda:p1.for_node(nodes[1]['qualification_node'],
               consumer_asof='2020-01-02T21:00:00+00:00'))
    reject('no_synthesized_state_for_unmaterialized_date',lambda:p1.for_node(nodes[2]['qualification_node']))
    wrong=nodes[1]|dict(score_at='2020-01-03T21:00:03+00:00')
    reject('consumer_score_not_arbitrarily_shifted',lambda:list(qualification_batches(q,[wrong])))
    verify('zero_real_body_opens',not touched)
    result=dict(status='PUBLIC_ARTIFICIAL_NEW_DAILY_CLOCK_ACTUAL_D65_C86_PASS',checks=check,pid=os.getpid(),
                dates=len(nodes),candidate_rows=3*21052,actual_body_reads=0,formula_calls=0,effects=False)
    with (HERE/'artificial_result.json').open('x') as f:
        json.dump(result,f,indent=2);f.write('\n')
    print(json.dumps(result),flush=True)

if __name__=='__main__':
    main()
