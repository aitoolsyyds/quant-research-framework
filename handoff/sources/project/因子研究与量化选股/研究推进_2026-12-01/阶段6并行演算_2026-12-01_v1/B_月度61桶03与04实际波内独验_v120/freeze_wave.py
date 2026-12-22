"""Freeze the monitor's own annual receipts and exact B118 comparisons."""
import json
from pathlib import Path
import sys
from collections import Counter
from monitor_wave import HERE, HASH, SLOTS, read, ref, require, save

def main():
    if len(sys.argv)!=3:
        raise SystemExit('freeze_wave.py MONITOR_EXIT_STATUS B119_AXIS_RECEIPT')
    c=int(sys.argv[1])
    statement,source=read(Path(sys.argv[2]))
    axis={(f"{r['bucket']:02}_{r['year']}"):r for r in statement['annual']}
    require(set(axis)==set(SLOTS),'B119_EXACT_AXIS')
    summary,sum_ref=read(HERE/'wave_comparison_summary.json')
    ledger=[json.loads(l) for l in (HERE/'wave_events.ndjson').read_text().splitlines()]
    require(ledger[0]['event']=='MONITOR_START' and ledger[-1]['event']=='MONITOR_EXIT'
         and ledger[0]['pid']==ledger[-1]['pid'] and ledger[-1]['exit']==c
         and ledger[-1]['summary']==sum_ref and summary['root_index']['sha256']==HASH
         and (c==0)==(summary['status']=='B120_COMPLETE_PASS'),'NATIVE_MONITOR_FINAL')
    exits={e['sequence']:e for e in ledger if e['event']=='DRAIN_EXIT'}
    starts={e['sequence']:e for e in ledger if e['event']=='DRAIN_START'}
    for n,e in exits.items():
        require((starts[n]['pid'],starts[n]['log'])==(e['pid'],e['log']),'MATCHING_DRAIN_PID')
    require(exits.keys()==starts.keys(),'DRAIN_SPAWN_EXIT_CLOSURE')
    ended={x['slot']:x for x in summary['results']}
    failed={x['slot']:x for x in summary['failed']}
    missing=set(summary['missing'])
    require(set(ended)|set(failed)|missing==set(SLOTS)
            and len(ended)+len(failed)+len(missing)==32,'EXACT_RESULT_PARTITION')
    all_states=Counter()
    linked=[]
    for slot,x in ended.items():
        s=axis[slot]; y=str(s['year'])
        require(x['status']=='VERIFIED' and x['native_exit']==0 and x['diff']==dict(sample=0,structure=0)
                and x['full_keys']==s['full_keys'] and x['sample_keys']==s['sample_keys']
                and x['ticket']['path']==s['planned']['comparison_ticket'],'FULL_EXACT_VERIFIED_ANNUAL_RESULT')
        for key in ('start','terminal','ticket','result'):
            p=Path(x[key]['path'])
            _,pinned=read(p,64*2**20 if key=='result' else 2**20)
            require(pinned==x[key],'CLOSED_ANNUAL_ARTIFACT_PIN')
            linked.append(pinned)
        r,_=read(Path(x['result']['path']),64*2**20)
        annual=r['years'][y]
        path=Path(x['result']['path']).with_name(f'comparison_{y}.json')
        detailed,detailed_ref=read(path,64*2**20)
        require(detailed_ref['sha256']==annual['result_sha256']
                and detailed['difference_counts']==dict(sample=0,structure=0)
                and detailed['full_keys']==s['full_keys'] and detailed['numerical_keys']==s['sample_keys'],
                'EXACT_FROZEN_INDEPENDENT_DETAIL')
        linked.append(detailed_ref)
        all_states.update(detailed['all_states'])
    totals=dict(keys=sum(x['full_keys'] for x in ended.values()),samples=sum(x['sample_keys'] for x in ended.values()))
    require(totals['keys']==summary['total_verified_keys']==sum(all_states.values())
         and totals['samples']==summary['total_verified_samples'],'FULL_VERIFIED_SUMMARY')
    root_counted=set()
    root_receipts=[]
    for file in sorted(HERE.glob('root_accepted_*.json')):
        item,item_ref=read(file)
        matched,underlying=read(Path(item['controller_receipt']['path']))
        slots=set(item['scope'])
        require(underlying==item['controller_receipt'] and item['excluded_from_new_root_count'] is True
                and slots==set(matched['jobs']) and slots<=ended.keys() and not slots&root_counted,
                'EXACT_PREVIOUS_CONTROLLER_CREDIT')
        require(all(matched['jobs'][s]['comparison']==ended[s]['result'] for s in slots)
                and item['keys']==sum(ended[s]['full_keys'] for s in slots)
                and item['samples']==sum(ended[s]['sample_keys'] for s in slots),'NO_DUPLICATE_ROOT_CREDIT')
        root_counted.update(slots)
        root_receipts.append(item_ref)
    pending=set(ended)-root_counted
    producer_failures={}
    for file in sorted(HERE.glob('*_production_failure.json')):
        error,error_ref=read(file)
        require(error['slot'] in missing and error['producer_native_exit']!=0
                and error['comparison_started'] is error['payload_opened'] is False,
                'NATIVE_FAILED_WITHOUT_AUTHORIZED_TICKET')
        producer_failures[error['slot']]=dict(status='FAILED_RSS_'+error['slot'],evidence=error_ref)
    stamp=save('readback_and_native_summary.json',dict(status=summary['status'],root_index=summary['root_index'],
          monitor_pid=ledger[-1]['pid'],monitor_native_exit=c,accepted_by_this_comparator=len(ended),
          failed=len(failed),missing=sorted(missing),totals=totals,all_states=all_states,
          previously_root_accepted=sorted(root_counted),root_prior_receipts=root_receipts,
          remaining_scope_for_root=sorted(pending),
          remaining_keys_for_root=sum(ended[s]['full_keys'] for s in pending),
          remaining_samples_for_root=sum(ended[s]['sample_keys'] for s in pending),
          maximums={k:max((x[k] for x in ended.values()),default=None) for k in ('control_bytes','peak_rss','max_abs_error')},
          maximum_encoded_bytes=max((x['budget']['current_payload'] for x in ended.values()),default=None),
          maximum_arrow_bytes=max((x['budget']['arrow'] for x in ended.values()),default=None),
          completed_drain_count=len(exits),producer_failures_without_tickets=producer_failures,effects=False,independent_expectations_recomputed=False,
          monitor_payload_opens=0))
    own=[]
    for p in sorted(HERE.iterdir()):
        if p.is_file():
            own.append(ref(p,p.read_bytes()))
    manifest=save('delivery_manifest.json',dict(status='B120_FROZEN_COMPARATOR_EVIDENCE',own=own,linked=linked,
         b119_source=source,summary=sum_ref,native_summary=stamp,verified_bucket_years=len(ended),
         failed=sorted(failed),missing=sorted(missing),root_project_acceptance_pending=bool(pending),effects=False))
    print(json.dumps(dict(manifest=manifest,totals=totals,verified=len(ended),failures=len(failed),missing=len(missing)),ensure_ascii=False))

if __name__=='__main__':
    main()
