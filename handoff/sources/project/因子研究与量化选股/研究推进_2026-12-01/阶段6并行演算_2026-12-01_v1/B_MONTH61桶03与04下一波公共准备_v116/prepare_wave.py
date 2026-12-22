"""Prepare a fixed A97 scope with B101's existing independent selection code."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
B101=NUM/'B_MONTH61后续60桶通用独立预期准备_v101'
PIN='034e1e54fcdd4866ba0e584f5814ac2759c3ecf9d2e924b49b2f6f21b943fa78'

def require(ok,why):
    if not ok:
        raise ValueError(why)

def load():
    manifest=(B101/'delivery_manifest.json').read_bytes()
    require(sha256(manifest).hexdigest()==PIN,'FROZEN_AGENT_B101_MANIFEST')
    p=B101/'adapter.py'
    ref,=[x for x in json.loads(manifest)['files'] if x['path']==str(p)]
    raw=p.read_bytes()
    require(len(raw)==ref['bytes'] and sha256(raw).hexdigest()==ref['sha256'],'FROZEN_B101_ADAPTER')
    m=ModuleType('_b116_b101_public')
    m.__file__=str(p)
    exec(compile(raw,str(p),'exec'),vars(m))
    return m,ref

def main():
    touched=[]
    def audit(event,args):
        if event=='open' and isinstance(args[0],(bytes,str,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if p.suffix in {'.parquet','.gz','.zip','.npz','.arrow'} or p.name in ('commit.json','production_result.json'):
                touched.append(str(p))
                raise ValueError('PUBLIC_METADATA_ONLY:'+p.name)
    sys.addaudithook(audit)
    m,adapter=load()
    p=HERE/'wave_03_04.json'
    config=json.loads(p.read_bytes())
    require(config['status']=='PUBLIC_PLANNING_ONLY' and config['effects'] is False
            and config['prepared_payload_allowed'] is False and config['serial'] is True
            and config['A97_schedule_sha256']==m.SCHEDULE,
            'EXACT_METADATA_ONLY_WAVE_CONFIG')
    wave=HERE/config['scope_directory']
    require(wave.parent==HERE and not wave.exists(),'FRESH_PUBLIC_SCOPE_DIRECTORY')
    wave.mkdir()
    schedule,inventory,sources=m.inventory()
    first=config['jobs'][0]['bucket']
    feeder,_,b,f,oracle,code=m.bootstrap(wave,first)
    rows=[]
    seen=set()
    for entry in config['jobs']:
        bucket=entry['bucket']
        years=entry['years']
        require(bucket not in seen and bucket in m.BUCKETS and tuple(years)==m.YEARS,'ALL_UNIQUE_WAVE_BUCKET_YEARS')
        source=inventory[bucket]['readset']
        spec=m.decode(source['path'],source)
        scope,meter=m.selected_scope(feeder,f,spec,inventory[bucket],bucket,years,sources)
        _,per,keys=m.anchors(scope,f)(None)
        planned=inventory[bucket]
        selected=scope['exact_prepared_parts']
        require(len(keys)==planned['sample_keys']==len(years)*1464 and
                scope['full_structure_keys']==planned['keys'] and
                scope['expected_frame_count']==planned['oracle_frames'] and
                scope['expected_frame_rows']==planned['oracle_rows_preclip'] and
                scope['expected_read_bytes']+sum(r['bytes'] for r in scope['public_reference_pins'].values())==
                    planned['oracle_encoded_upper_bytes']
                and len({q['path'] for q in selected})==scope['expected_file_count']
                and meter.get('payload',0)==0 and scope['pending_overlay_years']==[],'EXACT_A97_PUBLIC_AXIS_AND_READ_BUDGET')
        home=wave/f'bucket_{bucket:02}'
        home.mkdir()
        locked=m.save(home/'prespecified_scope.json',scope)
        target=B101/config['future_b101_activation_child']/home.name/'prespecified_scope.json'
        rows.append(dict(bucket=bucket,scope=locked,prospective_original_B101_scope_path=str(target),
             years=years,per_annual=[dict(year=int(y),full_keys=rec['full_keys'],sample_keys=rec['sample_keys'],
               full_key_sha256=rec['full_key_sha256'],sample_key_sha256=rec['sample_key_sha256'])
               for y,rec in scope['years'].items()],
             exact_prepared_parts=selected,exact_public_reference_pins=scope['public_reference_pins'],
             prepared_bytes=scope['expected_read_bytes'],prepared_files=scope['expected_file_count'],
             frame_count=scope['expected_frame_count'],frame_rows=scope['expected_frame_rows'],
             selected_natives=len(per),selected_sample_keys=len(keys),full_structure_keys=scope['full_structure_keys'],
             input_acceptance_scope=scope['input_acceptance_scope'],input_acceptance=scope['input_acceptance'],
             selected_early_no_history=[s for v in scope['years'].values() for s in v['early_no_history_cases']],
             existing_read_control_bytes=meter,
             prospective_budget=dict(encoded_prepared=scope['expected_read_bytes'],decoded_arrow=256*2**20,
                     rss=1024*2**20,output=64*2**20,reserve=8*2**30,threads=2,parallel_processes=1)))
        seen.add(bucket)
    require(seen=={3,4} and not touched,'B116_PUBLIC_WAVE_ONLY')
    total=dict(formal_keys=sum(x['full_structure_keys'] for x in rows),
               samples=sum(x['selected_sample_keys'] for x in rows),
               paid_prepared_encoded_bytes=sum(x['prepared_bytes'] for x in rows),
               prepared_parts=sum(x['prepared_files'] for x in rows),
               projected_frames=sum(x['frame_count'] for x in rows),
               projected_rows=sum(x['frame_rows'] for x in rows))
    require(total==dict(formal_keys=886452,samples=46848,paid_prepared_encoded_bytes=109232517,
                        prepared_parts=24,projected_frames=1402,projected_rows=236531),
            'INDEPENDENT_A97_TOTAL')
    out=m.save(HERE/'wave_public_binding.json',dict(status='PUBLIC_SCOPE_PREPARED_BODY_NOT_RELEASED',
           total=total,buckets=rows,pid=os.getpid(),A97=schedule,B101_adapter=adapter,
           prerequisites=dict(A104_production_plan='link exact frozen control before adopting execution',
               future_B101_root_activation_requires_scope_copy=True),
           prepared_source_body_opens=0,production_result_opens=0,comparison_or_expectation_calls=0,effects=False))
    print(json.dumps(dict(status='B116_PUBLIC_WAVE_AXIS_PASS',pid=os.getpid(),pin=out,**total,
         prepared_body_opens=0),ensure_ascii=False),flush=True)

if __name__=='__main__':
    sys.dont_write_bytecode=True
    main()

