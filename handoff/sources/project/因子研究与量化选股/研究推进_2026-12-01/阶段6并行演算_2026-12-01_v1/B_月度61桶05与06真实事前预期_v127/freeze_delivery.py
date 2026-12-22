"""Bind successful B101 receipts and verify the once-per-prepared-object ledger."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys

from run_expectations import HERE, PHASES, need, pinned

def pin(p,raw=None):
    p=Path(p)
    raw=p.read_bytes() if raw is None else raw
    return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())

def document(p):
    p=Path(p)
    raw=p.read_bytes()
    return json.loads(raw),pin(p,raw)

def save(name,data):
    p=HERE/name
    raw=(json.dumps(data,ensure_ascii=False,sort_keys=True,indent=2)+'\n').encode()
    with p.open('xb') as f:
        f.write(raw)
    return pin(p,raw)

def main(index_path,index_sha):
    index,index_pin=document(index_path)
    need(index_pin['sha256']==index_sha,'EXACT_CONTROLLER_INDEX')
    events=[json.loads(x) for x in (HERE/'native_stages.ndjson').read_text().splitlines()]
    native_tool,_=document(HERE/'native_tool_receipt.json')
    start,stop=events[0],events[-1]
    need(start['event']=='WRAPPER_START' and stop['event']=='WRAPPER_EXIT'
         and start['pid']==stop['pid']==native_tool['wrapper_pid']
         and stop['exit']==native_tool['exit'] and start['index_sha256']==index_sha,
         'EXACT_WRAPPER_ACTUAL_EXIT')
    launches={(x['bucket'],x['phase']):x for x in events if x['event']=='START'}
    exits={(x['bucket'],x['phase']):x for x in events if x['event']=='EXIT'}
    need(len(events)==2*len(exits)+2 and launches.keys()==exits.keys()
         and all(x['pid']==launches[k]['pid'] and x['log']==launches[k]['log'] for k,x in exits.items()),
         'NO_MISSING_OR_DUPLICATE_STAGE_EXIT')
    receipts=[]; linked=[]; sources=set(); total=Counter(); states=Counter()
    for ref in index['releases']:
        rel=json.loads(pinned(ref))
        n=rel['bucket']
        scope_ref=rel['scope']
        home=Path(scope_ref['path']).parent
        registry=json.loads(pinned(scope_ref))
        actual={}
        for phase,leaf in PHASES.items():
            row=exits.get((n,phase))
            if row is None or row['exit']!=0 or not row['receipt_present']:
                break
            result,rref=document(home/leaf)
            need(result['scope']==scope_ref and result['release_sha256']==ref['sha256']
                 and result['pid']==row['pid'] and result['effects'] is False
                 and result['original_source_opens']==result['production_result_opens']==0
                 and result['peak_rss_bytes']<=rel['budgets']['rss']
                 and result['stats'].get('arrow_bytes',0)<=rel['budgets']['decoded_arrow'],
                 'EXACT_STAGE_RECEIPT_AND_RESOURCE')
            actual[phase]=dict(receipt=rref,reads=result['bytes'],pid=row['pid'],exit=row['exit'],
              resources=dict(rss=result['peak_rss_bytes'],stats=result['stats']))
            if phase=='input':
                source_map={x['path']:x for x in rel['prepared_parts']}
                read_events=[e for e in result['read_events'] if e['lane']=='payload']
                expected={x['path']:{k:x[k] for k in ('bytes','sha256')} for x in source_map.values()}
                observed={e['path']:{k:e[k] for k in ('bytes','sha256')} for e in read_events}
                need(result['status']=='PASS_INPUT_ONLY' and
                     len(read_events)==len(observed)==len(expected)==registry['expected_file_count']
                     and all(e['opens']==1 for e in read_events)
                     and observed==expected and not sources.intersection(expected)
                     and result['bytes']['payload']==registry['expected_read_bytes']
                     and result['stats']['full_hash_frames']==registry['expected_frame_count']
                     and result['stats']['decoded_rows']==registry['expected_frame_rows'],'EXACT_ONCE_PREPARED_READ_LEDGER')
                sources.update(expected)
                total.update(prepared_bytes=result['bytes']['payload'],prepared_files=len(expected),
                             full_hash_frames=result['stats']['full_hash_frames'],decoded_rows=result['stats']['decoded_rows'])
            else:
                status='INDEPENDENT_EXPECTATIONS_COMPUTED' if phase=='expected' else 'PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES'
                need(result['status']==status and result['bytes'].get('payload',0)==0
                     and result['keys']==registry['independent_samples'],'NO_PREPARED_PAYLOAD_REREAD_AND_EXACT_SAMPLES')
        if set(actual)==set(PHASES):
            ready,rref=document(home/'EXPECTED_READY.json')
            need(ready['status']=='EXPECTED_READY' and ready['bucket']==n
                 and ready['scope']==scope_ref and ready['release_sha256']==ref['sha256']
                 and ready['readback']==actual['readback']['receipt'] and not ready['pending_overlay_years']
                 and ready['effects'] is False and ready['production_result_opens']==ready['original_source_opens']==0
                 and ready['years'].keys()==registry['years'].keys()
                 and len(ready['files'])==len({p['path'] for p in ready['files']})
                 and {p['path'] for p in ready['files']}=={
                     str(f) for f in home.rglob('*') if f.is_file() and f.name!='EXPECTED_READY.json'},
                 'EXPECTED_READY_EXACT_INPUT_OUTPUT_PINS')
            for y,rec in ready['years'].items():
                before=registry['years'][y]
                for field in ('full_keys','full_key_sha256','sample_keys'):
                    need(rec[field]==before[field],'UNCHANGED_PREREGISTERED_YEAR:'+y)
                need(rec['sample_keys_sha256']==before['sample_key_sha256'],'UNCHANGED_SAMPLE_HASH:'+y)
                need(sum(rec['states'].values())==rec['sample_keys'],'EXACT_SAMPLE_STATE_COUNTS')
                states.update(rec['states'])
            actual_output=[pin(Path(f['path'])) for f in ready['files']]
            need(actual_output==ready['files'],'FROZEN_BUCKET_ARTIFACT_SHAS')
            physical=rref['bytes']+sum(f['bytes'] for f in actual_output)
            need(physical<=rel['budgets']['output'],'OUTPUT_CAP')
            total.update(sample_keys=ready['independent_samples'],formal_keys=registry['full_structure_keys'])
            linked.extend([rref,*ready['files']])
            receipts.append(dict(bucket=n,status='EXPECTED_READY',release=ref,stages=actual,expected_ready=rref,
                owned_output_bytes=physical,formal_keys=registry['full_structure_keys'],sample_keys=ready['independent_samples']))
        else:
            receipts.append(dict(bucket=n,status='FAILED_OR_UNFINISHED_PHASE_RETAINED',release=ref,
                                 stages=actual))
    if stop['exit']==0:
        need(total['prepared_bytes']==index['prepared_once_bytes']
             and total['sample_keys']==index['independent_samples']==sum(states.values())
             and total['formal_keys']==index['full_keys'] and sum(x['status']=='EXPECTED_READY' for x in receipts)==2,
             'COMPLETE_BOTH_BUCKETS_AND_KEYS')
    out=save('expectation_summary.json',dict(
        status='B127_EXPECTED_READY_BOTH_BUCKETS' if stop['exit']==0 else 'B127_PARTIAL_NATIVE_FAILURE_RETAINED',
        controller=index_pin,totals=total,sample_states=states,buckets=receipts,native_pid=start['pid'],
        native_pty=native_tool['session'],native_exit=stop['exit'],
        peak_native_children_rss_bytes=max(x['children_max_rss_bytes'] for x in exits.values()),
        original_source_opens=0,production_result_opens=0,effects=False))
    own=[pin(p) for p in sorted(HERE.iterdir()) if p.is_file()]
    m=save('delivery_manifest.json',dict(status='B127_FROZEN_NATIVE_EXPECTATION_PREPARATION',
         expected_ready_is_complete=stop['exit']==0,summary=out,files=own,linked=linked,effects=False))
    for f in own+[x['expected_ready'] for x in receipts if x['status']=='EXPECTED_READY']:
        need(pin(Path(f['path']))==f,'EXACT_WRITTEN_MANIFEST_READBACK')
    print(json.dumps(dict(summary=out,manifest=m,totals=total,expected_ready=[
        x['expected_ready'] for x in receipts if x['status']=='EXPECTED_READY']),ensure_ascii=False))

if __name__=='__main__':
    main(sys.argv[1],sys.argv[2])
