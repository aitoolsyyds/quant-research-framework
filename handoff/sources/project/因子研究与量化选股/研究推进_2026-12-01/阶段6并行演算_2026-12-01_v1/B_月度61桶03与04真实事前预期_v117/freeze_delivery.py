"""Read back the six receipts and freeze the two B117 expectation packs."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
from run_released import HERE, B101, INDEX, INDEX_SHA, PHASES, need

def read(path):
    data=path.read_bytes()
    return dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest()),data

def doc(path):
    ref,data=read(path)
    return ref,json.loads(data)

def save(name, data):
    p=HERE/name
    with p.open('x',encoding='utf-8') as f:
        json.dump(data,f,ensure_ascii=False,sort_keys=True,indent=2)
        f.write('\n')
    return read(p)[0]

def main():
    native=[json.loads(line) for line in (HERE/'native_stages.ndjson').read_text().splitlines()]
    exits=[x for x in native if x['event']=='EXIT']
    need([(x['bucket'],x['phase'],x['exit']) for x in exits]==[(b,s,0) for b in (3,4) for s in PHASES]
         and native[-1]['event']=='WRAPPER_EXIT' and native[-1]['exit']==0,'SIX_NATIVE_ZERO_EXITS')
    index_ref,index=doc(INDEX)
    need(index_ref['sha256']==INDEX_SHA,'AUTHORITY_DRIFT')
    out=[];linked=[];all_counts=Counter();all_payload_paths=set()
    for b,rel_ref in zip((3,4),index['releases']):
        exact,rel=doc(Path(rel_ref['path']))
        need(exact==rel_ref,'FROZEN_RELEASE')
        home=B101/'wave_03_04_public_v116'/f'bucket_{b:02}'
        pin,r=doc(home/'EXPECTED_READY.json')
        need(r['status']=='EXPECTED_READY' and r['bucket']==b and r['release_sha256']==rel_ref['sha256']
             and r['scope']==rel['scope'] and r['independent_samples']==23424 and len(r['years'])==16
             and r['effects'] is False and r['production_result_opens']==r['original_source_opens']==0,
             'EXPECTED_READY_SCOPE')
        need({f['path'] for f in r['files']}=={str(p) for p in home.rglob('*') if p.is_file() and p.name!='EXPECTED_READY.json'},
             'ALL_OWN_OUTPUT_FILES')
        for f in r['files']:
            need(read(Path(f['path']))[0]==f,'ARTIFACT_PIN_DRIFT')
        src={p['path']:p for p in rel['prepared_parts']}
        state=Counter()
        for y in r['years'].values():
            need(y['sample_keys']==1464 and sum(y['states'].values())==1464,'FROZEN_ANNUAL_SAMPLES')
            state.update(y['states'])
        all_counts.update(state)
        stage_read={}
        receipts={}
        for s,leaf in PHASES.items():
            p,rs=doc(home/leaf)
            expected_status={'input':'PASS_INPUT_ONLY','expected':'INDEPENDENT_EXPECTATIONS_COMPUTED',
                 'readback':'PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES'}[s]
            need(rs['effects'] is False and rs['status']==expected_status and rs['scope']==rel['scope']
                 and rs['release_sha256']==rel_ref['sha256'] and rs['original_source_opens']==rs['production_result_opens']==0,
                 'STAGE_SCOPE')
            stage_read[s]=dict(io=rs['bytes'],rss_receipt=rs['peak_rss_bytes'],stats=rs['stats'])
            receipts[s]=p
            if s=='input':
                opened=[x for x in rs['read_events'] if x['lane']=='payload']
                need(len(opened)==len(src)==12 and {x['path'] for x in opened}==set(src)
                     and {x['path']:x['bytes'] for x in opened}=={k:v['bytes'] for k,v in src.items()}
                     and rs['bytes']['payload']==sum(x['bytes'] for x in src.values())
                     and all_payload_paths.isdisjoint(src),'ONLY_DECLARED_PREPARED_ONCE')
                all_payload_paths.update(src)
            else:
                need(rs['bytes'].get('payload',0)==0 and rs['keys']==23424,'NO_PREPARED_REREAD')
        need(r['readback']==receipts['readback'],'FROZEN_READBACK')
        out.append(dict(bucket=b,expected_ready=pin,receipts=receipts,prepared_original_data_bytes=stage_read['input']['io']['payload'],
             read_ledger=stage_read,states=state,full_keys=sum(y['full_keys'] for y in r['years'].values()),samples=23424,
             complete_output_bytes=pin['bytes']+sum(x['bytes'] for x in r['files'])))
        linked.extend([pin,*r['files']])
    need(sum(q['prepared_original_data_bytes'] for q in out)==index['prepared_once_bytes']==109232517
         and sum(q['full_keys'] for q in out)==886452 and len(all_payload_paths)==24,'TOTAL_WAVE_COUNTS')
    summary=save('expectation_summary.json',dict(status='B117_EXPECTED_READY_BOTH_BUCKETS',release_index=index_ref,buckets=out,
         sample_states=all_counts,samples=46848,full_structure_keys=886452,prepared_files_read_once=24,prepared_bytes=109232517,
         max_child_rss_bytes=max(x['children_max_rss_bytes'] for x in exits),native_pty=55296,native_pid=66459,native_exit=0,
         original_source_opens=0,production_result_opens=0,effects=False))
    own=[read(p)[0] for p in sorted(HERE.iterdir()) if p.is_file()]
    freeze=save('delivery_manifest.json',dict(status='FROZEN_B117_INDEPENDENT_EXPECTATIONS',summary=summary,own=own,linked=linked))
    print(json.dumps(dict(summary=summary,freeze=freeze,ready=[x['expected_ready'] for x in out],
                          own_members=len(own),linked=len(linked)),ensure_ascii=False))

if __name__=='__main__':
    main()
