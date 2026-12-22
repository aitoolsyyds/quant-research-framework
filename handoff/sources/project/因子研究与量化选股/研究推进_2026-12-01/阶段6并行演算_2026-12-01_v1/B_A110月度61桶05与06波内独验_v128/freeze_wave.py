"""Verify and freeze the exact A110 annual comparison handoff."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys
from monitor_wave import HERE, A110, B120, INDEX_SHA, POLICY_SHA, CTL, SLOTS, need, pin

def doc(path,maximum=64*2**20):
    p=Path(path)
    need(p==p.resolve() and p.is_file() and p.stat().st_size<=maximum,'CONTROL_OR_OUTPUT_READBACK_ONLY')
    raw=p.read_bytes()
    return json.loads(raw),pin(p,raw)

def save(name,obj):
    p=HERE/name
    raw=(json.dumps(obj,sort_keys=True,ensure_ascii=False,indent=2)+'\n').encode()
    with p.open('xb') as f:
        f.write(raw)
    return pin(p,raw)

def main(exit_code):
    summary,summary_ref=doc(HERE/'wave_comparison_summary.json')
    index,index_ref=doc(A110)
    need(index_ref['sha256']==INDEX_SHA and summary['root_index']==index_ref and
         summary['policy']['sha256']==POLICY_SHA and summary['policy']==index['comparison']['wave_policy'],
         'EXACT_A110_FINAL_IDENTITY')
    control,control_ref=doc(Path(summary['production_terminal']['path']))
    need(control_ref==summary['production_terminal'],'EXACT_NATIVE_PRODUCER_TERMINAL')
    ledger=[json.loads(x) for x in (HERE/'wave_events.ndjson').read_text().splitlines()]
    tool,_=doc(HERE/'native_tool_receipt.json')
    need(ledger[0]['event']=='MONITOR_START' and ledger[-1]['event']=='MONITOR_EXIT' and
         ledger[0]['pid']==ledger[-1]['pid']==tool['native_pid'] and
         ledger[-1]['exit']==tool['native_exit']==exit_code and ledger[-1]['summary']==summary_ref,
         'EXACT_MONITOR_START_EXIT_AND_SESSION')
    job={f"{x['bucket']:02}_{x['year']}":x for x in index['releases']}
    starts={x['sequence']:x for x in ledger if x['event']=='DRAIN_START'}
    ends={x['sequence']:x for x in ledger if x['event']=='DRAIN_EXIT'}
    need(starts.keys()==ends.keys() and all((x['pid'],x['log'])==(starts[k]['pid'],starts[k]['log'])
         for k,x in ends.items()),'EVERY_DRAIN_PID_HAS_NATIVE_EXIT')
    scope=summary['results']
    ok={r['slot']:r for r in scope}
    failed={x['slot']:x for x in summary['failed']}
    missing=set(summary['missing'])
    need(len(ok)==len(scope) and set(ok)|set(failed)|missing==set(job)==set(SLOTS)
         and len(ok)+len(failed)+len(missing)==32,'NONOVERLAPPING_COMPLETE_TERMINAL_PARTITION')
    emitted=[x for x in ledger if x['event']=='ANNUAL_RECEIPT']
    need(len(emitted)==len({x['slot'] for x in emitted})==len(ok)+len(failed),'UNIQUE_LOCAL_RECEIPT_BY_YEAR')
    archive=Path(index['A104_manifest']['path']).parent/'runs'/index['archive']
    bridge=Path(index['comparison']['comparator']['path'])
    owned=bridge.parent/f"wave_{index['archive']}"
    read_links=[];all_values=Counter();sample_values=Counter()
    for key,row in ok.items():
        y=key.split('_')[1]
        need(row['native_exit']==0 and row['full_keys']==job[key]['keys'] and row['sample_keys']==1464
             and row['diff']==dict(structure=0,sample=0) and
             Path(row['ticket']['path'])==archive/f'job_{key}/comparison_ticket.json','EXACT_YEAR_SCOPE_AND_EXIT')
        receipts={}
        for k in ('ticket','start','terminal','result'):
            p=Path(row[k]['path'])
            x,ref=doc(p)
            need(ref==row[k],'FROZEN_YEAR_LINK:'+k)
            if k=='result':
                need(p.parent.parent==owned and p.name=='result.json','OWNED_B121_COMPARISON_RESULT')
            receipts[k]=x
            read_links.append(ref)
        x=receipts['result']
        need(x['pid']==row['pid'] and x['readset_sha256']==row['ticket']['sha256']
             and x['raw_market_opens']==x['A73_quote_payload_opens']==x['not_released_results_opened']==x['labels_or_effects']==0,
             'NO_SOURCE_OR_EFFECT_READS')
        d,detail=doc(Path(row['result']['path']).with_name(f'comparison_{y}.json'))
        leaf=x['years'][y]
        need(leaf['result_sha256']==detail['sha256'] and d['difference_counts']==row['diff']
             and d['full_keys']==row['full_keys'] and d['numerical_keys']==row['sample_keys'],
             'FROZEN_ANNUAL_ARITHMETIC_AND_STRUCTURE')
        all_values.update(d['all_states'])
        sample_values.update(leaf['sample_states'])
        read_links.append(detail)
    total_keys=sum(x['full_keys'] for x in ok.values())
    total_samples=sum(x['sample_keys'] for x in ok.values())
    need(total_keys==summary['total_verified_keys']==sum(all_values.values())
         and total_samples==summary['total_verified_samples']==sum(sample_values.values()) and
         (exit_code==0)==((len(ok),total_keys,total_samples)==(32,834785,46848)),
         'EXACT_FULL_WAVE_POSTCONDITION')
    already=set();root_receipts=[]
    for p in sorted(CTL.glob('A110*.json')):
        if '中控限定验收' not in p.name:
            continue
        d,pr=doc(p)
        years=d.get('jobs',{})
        if not isinstance(years,dict) or not years or not set(years)<=set(ok):
            continue
        if not all(isinstance(x,dict) and x.get('comparison')==ok[k]['result'] for k,x in years.items()):
            continue
        new=set(years)-already
        if new:
            root_receipts.append(dict(ref=pr,scope=sorted(years),freshly_credited_to_this_manifest=sorted(new)))
            already.update(years)
    pending=set(ok)-already
    out=save('readback_and_native_summary.json',dict(status=summary['status'],
       verified_bucket_years=len(ok),original_ticket_verification_only=True,completed_drain_count=len(ends),
       formal_keys=total_keys,independent_samples=total_samples,failed=sorted(failed),missing=sorted(missing),
       producer_reported_failures=control.get('failures',[]),
       previously_root_accepted=sorted(already),controller_acceptance_refs=root_receipts,
       pending_controller_scope=sorted(pending),pending_controller_keys=sum(ok[k]['full_keys'] for k in pending),
       pending_controller_samples=sum(ok[k]['sample_keys'] for k in pending),
       annual_result_state_counts=all_values,sample_state_counts=sample_values,
       peak_comparison_rss_bytes=max((x['peak_rss'] for x in scope),default=0),
       max_arrow_bytes=max((x['budget']['arrow'] for x in scope),default=0),
       max_encoded_bytes=max((x['budget']['current_payload'] for x in scope),default=0),
       max_control_bytes=max((x['control_bytes'] for x in scope),default=0),
       max_absolute_sample_difference=max((x['max_abs_error'] for x in scope),default=0),
       native_pid=tool['native_pid'],native_pty=tool['native_pty'],native_exit=exit_code,
       effect_calls=0,independent_expectations_recomputed=False))
    own=[pin(x,x.read_bytes()) for x in sorted(HERE.iterdir()) if x.is_file()]
    m=save('delivery_manifest.json',dict(status='B128_FROZEN_SCOPED_INDEPENDENT_RESULTS',
        readback=out,monitor_summary=summary_ref,source_release=index_ref,producer_terminal=control_ref,
        files=own,linked=read_links,verified_bucket_years=len(ok),missing=sorted(missing),
        effect_calls=0))
    print(json.dumps(dict(manifest=m,summary=out,verified=len(ok),keys=total_keys,samples=total_samples,
        failed=sorted(failed),missing=sorted(missing),root_already_counted=len(already)),ensure_ascii=False))

if __name__=='__main__':
    main(int(sys.argv[1]))
