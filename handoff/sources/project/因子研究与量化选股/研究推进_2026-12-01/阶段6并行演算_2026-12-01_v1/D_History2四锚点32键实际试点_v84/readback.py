"""Read D84 output/control metadata only. It never reopens the prepared finance payload."""
import ast
from collections import Counter
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

H=Path(__file__).resolve().parent


def pin(p):
    b=p.read_bytes()
    return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest()),b


def checked(ref):
    p,b=pin(Path(ref['path']))
    assert p==ref
    return b


def read(p):
    q,b=pin(p)
    return json.loads(b),q


def save(n,d):
    p=H/n
    with p.open('x') as f:
        json.dump(d,f,ensure_ascii=False,indent=2);f.write('\n')
    return pin(p)[0]


def key(r):
    return r['period_id'],r['source_id'],r['security_id'],r['signal_available_at']


def measure(plan,snapshot,ledger,native):
    items={q['path']:q for q in snapshot['input_objects']}
    started={}
    returned={}
    controls=0
    taps=[]
    errors=[]
    for event in ledger:
        st=event['status']; path=event.get('path')
        if st=='STARTED_D83_REAL_INPUT':
            assert event['pid']==native['pid'] and event['calculation_scope']==32
        if st=='READ_STARTED' and event['role']=='prepared':
            assert path in items and path not in started and event['expected_bytes']==items[path]['bytes']
            started[path]=event
        elif st=='READ_RETURNED':
            if path in items:
                assert path in started and path not in returned
                returned[path]=event
            else: controls+=event['actual_bytes']
        elif st=='TAPE_PART_BOUND':
            taps.append(event)
        elif st=='FAILED_RETAINED':
            errors.append(event)
    for got,(part,contract) in zip(taps,plan['ordered_tape_parts'].items()):
        assert got['part']==part and got['rows']==contract['rows'] and got['rss_bytes']<=plan['caps']['rss_bytes']
    broken=[path for path,got in returned.items() if
            (got['actual_bytes'],got['sha256'],got['after'])!=(items[path]['bytes'],items[path]['sha256'],started[path]['before'])]
    result=dict(prepared_opens=len(started),prepared_completed_reads=len(returned),prepared_bytes=sum(x['actual_bytes'] for x in returned.values()),
           logged_control_bytes=controls,tape_parts_bound=len(taps),retained_rows=sum(x['rows'] for x in taps),
           mismatched_objects=broken,unfinished_reads=sorted(started.keys()-returned.keys()),retained_errors=errors,
           original_source_reads=0,prepared_readback_reads=0)
    if native['exit']==0:
        assert not errors and not broken and items.keys()==started.keys()==returned.keys()
        assert result['prepared_bytes']==39140529 and len(taps)==177 and result['retained_rows']==180986
    return result


def read_outputs(run,plan,prepared,snap):
    report,p=read(run/'results.json')
    assert report['status']=='D83_CALCULATION_ONLY_PENDING_INDEPENDENT_QA'
    assert report['objects']==535 and report['prepared_reads']==39140529 and report['keys']==32
    assert report['peak_rss_bytes']<=plan['caps']['rss_bytes']
    assert report['original_source_reads']==report['label_effect_calls']==0 and not report['actual_publication_claim']
    assert report['anchor_parts']==list(plan['anchors'])
    f=ast.parse(checked(plan['code']['context']))
    specs=next(x for x in f.body if isinstance(x,ast.Assign) and any(isinstance(a,ast.Name) and a.id=='SPECS' for a in x.targets))
    specs=ast.literal_eval(specs.value)
    states=Counter(); reasons=Counter(); rows=[]
    actual_loc_count=Counter()
    future=[]
    files=[]
    for period,expected in plan['anchors'].items():
        pkg,part_pin=read(run/(period+'.json')); files.append(part_pin)
        assert pkg['layout']=='SHARED_INPUT_LOCATORS_PLUS_ROW_DELTA_V1'
        assert set(pkg['shared_input_locators'])==set(specs) and len(pkg['rows'])==8
        for row in pkg['rows']:
            assert row['period_id']==period and row['signal_available_at']==expected['signal']
            assert row['origin']=='REAL' and row['actual_published_at'] is row['actual_available_at'] is None
            assert row['value_kind']=='decimal80_text'
            assert (row['project_version'],row['unit_basis'])==tuple(specs[row['source_id']])
            state=row['value_status']; why=row['reason']
            assert state in ('HELD','SOURCE_NULL','FINITE')
            val=row['raw_value']
            assert (val is not None)==(state=='FINITE')
            if state=='FINITE': assert Decimal(val).is_finite()
            else: assert why
            if row['latest_input_available_at'] is not None and datetime.fromisoformat(row['latest_input_available_at'])>datetime.fromisoformat(row['signal_available_at']):
                assert state=='HELD' and why=='FUTURE_REQUIRED_CONTEXT_CLOCK'
                future.append(key(row))
            assert row['shared_locator_set']==row['source_id']
            shared=pkg['shared_input_locators'][row['shared_locator_set']]
            delta=row['input_locators']
            assert shared==sorted(set(shared)) and delta==sorted(set(delta)) and not set(shared)&set(delta)
            locs=set(shared)|set(delta)
            for group in locs:
                for s in group.split('|'):
                    fields=s.split(':')
                    if fields[0]=='D73':
                        assert len(fields)==4
                        _,part,n,field=fields
                        lo,hi=prepared['ordered_tape_parts'][part]['ordinal_range']
                        assert lo<=int(n)<=hi and field in ('revenue','revenueusd','rnd')
                    else:
                        assert fields[0] in ('D81','D55')
            actual_loc_count[period]+=len(locs)
            rows.append(dict(key=key(row),state=state,reason=why,value=val,locators=len(locs)))
            states[(row['source_id'],state)]+=1
            reasons[str(why)]+=1
    assert {tuple(r['key']) for r in rows}=={key(q) for q in plan['target_keys']} and len(rows)==32
    seen_nodes=0
    for group,d in report['reference_node_accounting'].items():
        for k,details in d.items():
            truth=snap['own_node_scope'][k]['complete_reference_census']
            assert details['node_qualification']==truth
            if 'rank_cases' in details:
                assert sum(details['rank_cases'].values())==details['reference_eligible']==truth['ELIGIBLE']
                assert details['lag'] in snap['own_node_scope']
            else: assert details['rd_reference_eligible']==truth['ELIGIBLE']
            seen_nodes+=1
    return dict(status='D84_ALL32_RAW_CALCULATION_ROWS_PENDING_INDEPENDENT_QA',actual_coverage_rows=len(rows),
        state_counts={a+'|'+s:n for (a,s),n in states.items()},reason_counts=reasons,rows=rows,
        reference_node_accounting_groups=seen_nodes,future_context_held_keys=future,restored_locator_counts=actual_loc_count,
        peak_rss=report['peak_rss_bytes'],results=p,anchor_parts=files)


def main():
    pf,prep=read(H/'preflight.json')
    native,np=read(H/'native_execution.json')
    plan=json.loads(checked(pf['history2_plan']))
    src=json.loads(checked(pf['prepared_plan']))
    snap=json.loads(checked(pf['pre_kernel_snapshot']))
    path=Path(pf['run_output'])
    j=path/'read_ledger.jsonl'
    lp=None
    ledger=[]
    if j.is_file():
        lp,b=pin(j);ledger=[json.loads(s) for s in b.splitlines()]
    io=measure(src,snap,ledger,native)
    if native['exit']==0:
        d=read_outputs(path,plan,src,snap)
        assert sum(p.stat().st_size for p in path.iterdir() if p.is_file())<=plan['caps']['output_bytes']
    else:
        d=dict(status='D84_NATIVE_FAILURE_RETAINED_NO_AUTOMATIC_REREAD',
               existing_anchor_parts=[pin(p)[0] for p in path.glob('20????.json')],no_automatic_reread=True)
    r=save('readback.json',dict(**d,native_pid=native['pid'],actual_exit=native['exit'],
       native_session=native['session'],io=io,read_ledger=lp,labels_IC_effects=0))
    members={p:pin(H/p)[0] for p in ('README.md','readback.py')}
    result=save('delivery_manifest.json',dict(status=d['status'],members=members,
      preflight=prep,pre_kernel_input_snapshot=pf['pre_kernel_snapshot'],native=np,readback=r,
      immutable_source_plan=pf['history2_plan'],source_producer=pf['frozen_producer'],release=pf['release'],
      linked_ledger=lp,linked_results=d.get('results'),linked_parts=d.get('anchor_parts',d.get('existing_anchor_parts',[])),
      independent_QA_passed=False,broader_period_or_effects_complete=False))
    save('DATA_READY.json',dict(status=d['status'],manifest=result,actual_exit=native['exit'],
         prepared_bytes=io['prepared_bytes'],output_rows=d.get('actual_coverage_rows',0)))
    print(d['status'],io['prepared_bytes'],d.get('actual_coverage_rows',0),result['sha256'],flush=True)


if __name__=='__main__':
    main()
