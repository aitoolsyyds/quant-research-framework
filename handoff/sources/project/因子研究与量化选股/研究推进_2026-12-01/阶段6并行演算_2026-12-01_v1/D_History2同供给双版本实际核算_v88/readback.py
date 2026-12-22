"""Structural readback of D88 artifacts and ledger. No financial source or old values."""
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from fractions import Fraction
import gzip
import hashlib
import json
from pathlib import Path
import sys

import numpy as np

H=Path(__file__).resolve().parent
R=H/'run_v1'
ARMS=('strict_same_provider','conditional_subpool')


def key(row):
    return tuple(row[k] for k in ('source_id','period_id','security_id','signal_available_at'))


def pin(p):
    with p.open('rb') as f:
        sha=hashlib.file_digest(f,'sha256').hexdigest()
    return dict(path=str(p),bytes=p.stat().st_size,sha256=sha)


def read(p):
    return json.loads(p.read_bytes())


def lookup(pin_decl):
    path=Path(pin_decl['path'])
    assert pin(path)==pin_decl
    return read(path)


def main(native):
    run=read(R/'results.json')
    pre=read(R/'premath_snapshot.json')
    frozen=read(native)
    assert frozen['exit_code']==0 and run['rows']==64 and run['provider_identity']==pre['provider_identity']
    assert run['original_source_reads']==run['effect_calls']==0 and run['same_provider'] is True
    ledger=[json.loads(x) for x in (R/'read_ledger.jsonl').read_bytes().splitlines()]
    cap_record=ledger[0]
    assert cap_record['status']=='D88_STARTED' and cap_record['pid']==frozen['pid']
    assert ledger[-1]['status']=='D88_COMPLETE'
    plan_pin=next(p for p in cap_record['control_bootstrap_pins'] if p['path'].endswith('/provider_plan.json'))
    plan=lookup(plan_pin)
    refs={p['path']:p for p in [plan['roster'],*plan['references'],*(v for part in plan['ordered_tape_parts'].values()
                                                                     for v in part['tapes'].values())]}
    starts={}
    completed=set()
    for event in ledger:
        if event['status']=='READ_STARTED' and event['role']=='prepared':
            path=event['path']
            assert path in refs and path not in starts and event['expected_bytes']==refs[path]['bytes']
            starts[path]=event
        elif event['status']=='READ_RETURNED' and event['path'] in refs:
            path=event['path']
            assert path not in completed and path in starts and event['after']==starts[path]['before']
            assert (event['actual_bytes'],event['sha256'])==(refs[path]['bytes'],refs[path]['sha256'])
            completed.add(path)
    assert len(completed)==len(starts)==len(refs)==run['prepared_reads']==535
    assert sum(f['bytes'] for f in refs.values())==run['prepared_bytes']==39140529
    controls=sum(f['bytes'] for f in cap_record['control_bootstrap_pins'])+sum(
        e['actual_bytes'] for e in ledger if e['status']=='READ_RETURNED' and e['path'] not in refs)
    assert controls==run['control_bytes'] and controls<=16<<20
    assert run['rss_bytes']<=2<<30 and run['threads']==run['io_threads']==2
    assert sum(f.stat().st_size for f in R.iterdir())<=48<<20
    assert pre['status']=='COMMITTED_BEFORE_ANY_HISTORY2_KERNEL'
    typed_path=R/pre['membership_snapshot']['name']
    assert pin(typed_path)['sha256']==pre['membership_snapshot']['sha256']
    states_by_node={}
    counts_by_node={}
    with np.load(typed_path,allow_pickle=False) as z:
        native_ids=z['native']
        assert native_ids.dtype==np.int64 and len(set(native_ids))==21052
        matrix=z['state']
        assert matrix.shape==(69,21052) and set(np.unique(matrix))<={0,1,2}
        for node,a in zip(pre['node_order'],matrix,strict=True):
            n=node['node']['key']
            expected={label:int(np.count_nonzero(a==value)) for value,label in enumerate(('EXCLUDED','ELIGIBLE','UNKNOWN'))}
            assert expected==node['counts']
            states_by_node[n]={f'SHARADAR:{int(x)}' for x in native_ids[a==1]}
            counts_by_node[n]=expected
    assert len(states_by_node)==69
    expected={key(r) for r in pre['targets']}
    rows={}
    audit_summary={}
    for arm in ARMS:
        arm_rows={}
        audit_summary[arm]={}
        for period in sorted({k[1] for k in expected}):
            part=read(R/(arm+'_'+period+'.json'))
            assert part['layout']=='SHARED_INPUT_LOCATORS_PLUS_ROW_DELTA_V1'
            for row in part['rows']:
                k=key(row)
                assert k in expected and k not in arm_rows and len(k)==4
                assert row['origin']=='REAL' and row['actual_published_at'] is row['actual_available_at'] is None
                assert row['variant_key']==pre['adopted_variants'][row['source_id']][arm]
                assert key(row['strictD84result_ref']['key'])==k
                assert row['strictD84result_ref']['anchor_part']==pre['strict_D84_metadata_refs'][period]['anchor_part']
                assert row['value_status'] in {'FINITE','SOURCE_NULL','HELD'}
                assert set(row['input_locators']).isdisjoint(part['shared_input_locators'][row['shared_locator_set']])
                merged=set(row['input_locators']) | set(part['shared_input_locators'][row['shared_locator_set']])
                if row['value_status']=='FINITE':
                    assert Decimal(row['raw_value']).is_finite() and merged
                    assert datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(k[-1])
                    if row['raw_exact_rational_diagnostic'] is not None:
                        Fraction(row['raw_exact_rational_diagnostic'])
                else:
                    assert row['raw_value'] is None and row['raw_exact_rational_diagnostic'] is None and row['reason']
                arm_rows[k]={q:row[q] for q in ('source_id','period_id','security_id','signal_available_at','variant_key',
                           'value_status','reason','raw_value','raw_exact_rational_diagnostic','latest_input_available_at')}
                arm_rows[k]['field_locator_count']=len(merged)
            display=R/(arm+'_'+period+'.reference.jsonl.gz')
            by_kind=Counter()
            cohorts=defaultdict(dict)
            with gzip.open(display,'rt') as f:
                for line in f:
                    a=json.loads(line)
                    assert a['anchor']==period and a['node'] in states_by_node
                    kind,sid,node=a['kind'],a.get('security_id'),a['node']
                    by_kind[kind]+=1
                    if arm=='strict_same_provider':
                        if kind=='STRICT_RANK_MEMBER_INPUT':
                            assert sid in states_by_node[node]
                        continue
                    scope=cohorts[(a['source_id'],node)]
                    if kind=='REFERENCE_SCOPE':
                        assert 'start' not in scope and a['qualification']==counts_by_node[node]
                        scope['start']=True
                        scope['members']=set()
                        scope['result']={}
                    elif kind in ('RANK_MEMBER_INPUT','RD_MEMBER_INPUT'):
                        assert scope.get('start') and not scope.get('pre_math') and sid not in scope['members']
                        scope['members'].add(sid)
                        if kind=='RD_MEMBER_INPUT':
                            scope['result'][sid]=a['primary']
                    elif kind=='PRE_MATH_BOUNDARY' and scope.get('start') and not scope.get('pre_math'):
                        assert scope['members']==states_by_node[node]
                        scope['pre_math']=True
                    elif kind=='RANK_MEMBER_PRIMARY':
                        assert scope.get('pre_math') and sid not in scope['result']
                        scope['result'][sid]=a['primary']
                    elif kind=='REFERENCE_COUNTS':
                        assert scope.get('pre_math') and scope['result'].keys()==scope['members']
                        scope['final']=True
                        q=a['primary_partition']
                        calc=Counter(scope['result'].values())
                        assert all(q[name]==calc[state] for name,state in (
                            ('usable','USABLE'),('financial_unresolved','UNRESOLVED'),('true_source_null','TRUE_SOURCE_NULL'),
                            ('known_nonpositive','KNOWN_NONPOSITIVE'),('known_rejected','KNOWN_REJECTED'),
                            ('known_formula_exclusion','KNOWN_FORMULA_EXCLUSION')))
                        assert q['qualification_excluded']==counts_by_node[node]['EXCLUDED']
                        assert q['qualification_unknown']==counts_by_node[node]['UNKNOWN']
                        assert sum(q.values())==21052 and a['primary_counts_mutually_exclusive'] is True
                        assert a['additional_coverage_threshold'] is None
                        if scope['members']:
                            assert Fraction(a['usable_over_eligible_exact'])==Fraction(q['usable'],len(scope['members']))
            assert all(not m or m.get('final') for m in cohorts.values())
            audit_summary[arm][period]=dict(by_kind,closed_reference_censuses=sum(x.get('final',False) for x in cohorts.values()))
        assert set(arm_rows)==expected
        assert dict(Counter(v['value_status'] for v in arm_rows.values()))==run['arm_counts'][arm]
        rows[arm]=arm_rows
    paired=[{'strict_same_provider':rows[ARMS[0]][k],'conditional_subpool':rows[ARMS[1]][k]} for k in sorted(expected)]
    raw=dict(status='D88_EXECUTION_AND_STRUCTURE_READBACK_PASS_PENDING_INDEPENDENT_ARITHMETIC_QA',
             native=frozen,rows=64,keys_per_arm=32,declared_nodes=69,roster_slots=69*21052,
             arms=run['arm_counts'],reason_counts=run['arm_reason_counts'],audit_counts=audit_summary,
             prepared_objects=535,prepared_bytes=39140529,control_bytes=controls,output_bytes=sum(
                 f.stat().st_size for f in R.iterdir()),rss_bytes=run['rss_bytes'],paired_rows=paired,
             native_runtime_seconds=run['runtime_seconds'],original_source_or_legacy_values_opens=0,effect_calls=0)
    with (H/'readback.json').open('x') as f:
        json.dump(raw,f,ensure_ascii=False,indent=2);f.write('\n')
    print(raw['status'],raw['arms'],raw['audit_counts'],flush=True)


if __name__=='__main__':
    main(Path(sys.argv[1]))
