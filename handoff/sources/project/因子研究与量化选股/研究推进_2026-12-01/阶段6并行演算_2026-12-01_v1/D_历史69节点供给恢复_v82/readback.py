"""D82 verify actual input-only read ledger; never re-open the 535 payloads."""
import json
from collections import Counter
from hashlib import sha256
from pathlib import Path

H=Path(__file__).resolve().parent


def read(p,prior=None):
    b=p.read_bytes()
    t=dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
    if prior is not None:
        assert t==prior,p
    return json.loads(b),t


def write(n,d):
    p=H/n
    if p.exists():
        previous,pin=read(p)
        assert previous==d,p
        return pin
    with p.open('x') as f:
        json.dump(d,f,ensure_ascii=False,indent=2)
        f.write('\n')
    return read(p)[1]


def main():
    pre,prepin=read(H/'preflight_ready.json')
    assert pre['status']=='D82_EXACT_RELEASE_AND_PREPARED_STAT_MATCH'
    native,native_pin=read(H/'native_execution.json')
    plan,_=read(Path(pre['provider_plan']['path']),pre['provider_plan'])
    out=Path(pre['declared_run_output'])
    path=out/'read_ledger.jsonl'
    ledger_bytes=path.read_bytes() if path.is_file() else b''
    lines=[json.loads(s) for s in ledger_bytes.splitlines()]
    ledger_pin=dict(path=str(path),bytes=len(ledger_bytes),sha256=sha256(ledger_bytes).hexdigest()) if path.is_file() else None
    truth={p['path']:p for p in [plan['roster'],*plan['references'],
          *(q for r in plan['ordered_tape_parts'].values() for q in r['tapes'].values())]}
    initial=[e for e in lines if e['status']=='STARTED_D81_INPUT_ONLY']
    if initial:
        assert len(initial)==1 and initial[0]['pid']==native['pid'] and initial[0]['sha256']==pre['release']['sha256']
    started={}
    returned={}
    other_reads=0
    tape=[]
    for e in lines:
        st=e['status']; p=e.get('path')
        if st=='READ_STARTED' and e['role']=='prepared':
            assert p in truth and p not in started
            assert e['expected_bytes']==truth[p]['bytes']
            started[p]=e
        elif st=='READ_RETURNED' and p in truth:
            assert p in started and p not in returned
            returned[p]=e
        elif st=='READ_RETURNED':
            other_reads+=e['actual_bytes']
        elif st=='TAPE_PART_BOUND':
            tape.append(e)
    for e,(k,row) in zip(tape,plan['ordered_tape_parts'].items()):
        assert e['part']==k and e['rows']==row['rows'] and e['rss_bytes']<=pre['caps']['rss_bytes']
    body=sum(x['actual_bytes'] for x in returned.values())
    issues=[p for p,x in returned.items()
            if (x['actual_bytes'],x['sha256'])!=(truth[p]['bytes'],truth[p]['sha256'])
            or started[p]['before']!=x['after']]
    ready=None
    rpin=None
    result=out/'input_readiness.json'
    if native['exit']==0:
        assert not issues and truth.keys()==started.keys()==returned.keys()
        assert body==pre['caps']['prepared_bytes'] and len(tape)==177 and sum(e['rows'] for e in tape)==180986
        ready,rpin=read(result)
        assert ready['status']=='D81_REAL_INPUT_SUPPLY_PREPARED_PENDING_INDEPENDENT_QA'
        assert ready['pid']==native['pid'] and ready['prepared_reads']==body and ready['prepared_open_count']==535
        assert ready['original_source_reads']==ready['factor_label_effect_calls']==0
        assert ready['peak_rss']<=pre['caps']['rss_bytes'] and ready['meta_control_reads']<=pre['caps']['control_bytes']
        assert ready['meta_control_reads']>=other_reads
        assert ledger_pin['bytes']+rpin['bytes']<=pre['caps']['output_bytes']
        assert ready['source_null_absence_proof_count']==0
        fields={p['node']['key']:p for p in plan['nodes']}
        nodes=ready['nodes']
        assert len(nodes)==len(fields)==69
        assert set(fields)=={n['node']['key'] for n in nodes}
        for n in nodes:
            original=fields[n['node']['key']]
            assert n['node']==original['node'] and n['fields']==sorted(original['necessary_numeric_fields'])
            assert n['formula_calls']==0
            assert sum(n['qualification_counts'].values())==21052
            assert sum(n['case_counts'].values())==n['qualification_counts']['ELIGIBLE']
        counts=Counter()
        cases=Counter()
        for n in nodes:
            counts.update(n['qualification_counts'])
            cases.update(n['case_counts'])
        st='D82_COMPLETE_INPUT_ONLY_PENDING_INDEPENDENT_PROVIDER_QA'
        metrics=dict(nodes=69,qualification=counts,carrier_cases=cases,bindings=ready['counts'],peak_rss_bytes=ready['peak_rss'],
                      prepared_open_once_pass=True,readiness=rpin,elapsed=ready['elapsed'])
    else:
        assert not result.exists(),'NATIVE_FAILURE_WITH_COMPLETION_NEEDS_EXPLICIT_RECONCILIATION'
        st='D82_FAILED_OR_UNKNOWN_NATIVE_TERMINAL_RETAINED'
        metrics=dict(prepared_pins_with_discrepancy=issues,unmatched_started=list(started.keys()-returned.keys()),
                     retained_errors=[x for x in lines if x['status']=='FAILED_RETAINED'],no_automatic_reread=True)
    rb=write('readback.json',dict(status=st,actual_exit=native['exit'],pid=native['pid'],session=native['session'],
             ledger=ledger_pin,source_body_reopened=0,prepared_payload_reopened=0,formula_label_or_effect_calls=0,
             read_started_count=len(started),read_returned_count=len(returned),prepared_bytes_read=body,bound_tape_parts=len(tape),
             retained_rows=sum(t['rows'] for t in tape),**metrics))
    _,first=read(Path(pre['D80_manifest']['path']),pre['D80_manifest'])
    def pin_file(f):
        p=H/f; b=p.read_bytes()
        return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
    manifest=write('delivery_manifest.json',dict(status=st,members={n:pin_file(n) for n in ('README.md','readback.py','readback_packaging_attempt1.json')},
          retained_D80_failure=first,formal_preflight=prepin,native=native_pin,readback=rb,linked_ledger=ledger_pin,
          linked_input_readiness=rpin,D81_frozen_producer=pre['producer'],release=pre['release'],independent_provider_QA_passed=False,effects_released=False))
    write('DATA_READY.json',dict(status=st,manifest=manifest,body_bytes=body,actual_terminal_exit=native['exit']))
    print(st,len(returned),body,len(tape),manifest['sha256'],flush=True)


if __name__=='__main__':
    main()
