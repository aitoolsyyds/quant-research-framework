"""Generate one wave's metadata by reusing B101's locked A97 axes."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import resource
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
B101=NUM/'B_MONTH61后续60桶通用独立预期准备_v101'
B101_DELIVERY='034e1e54fcdd4866ba0e584f5814ac2759c3ecf9d2e924b49b2f6f21b943fa78'
MIB=2**20

def need(t,why):
    if not t:
        raise ValueError(why)

def pin(p,raw):
    return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())

def adapter():
    manifest=(B101/'delivery_manifest.json').read_bytes()
    need(sha256(manifest).hexdigest()==B101_DELIVERY,'FROZEN_B101_MANIFEST')
    code=B101/'adapter.py'
    raw=code.read_bytes()
    entry,=[q for q in json.loads(manifest)['files'] if q['path']==str(code)]
    need(pin(code,raw)==entry,'FROZEN_B101_ADAPTER')
    m=ModuleType('_b121_original_b101')
    m.__file__=str(code)
    exec(compile(raw,str(code),'exec'),vars(m))
    return m,entry

def main(cfg_path):
    cfg_path=Path(cfg_path)
    need(cfg_path.parent==HERE and cfg_path==cfg_path.resolve(),'OWN_PUBLIC_CONFIG')
    raw=cfg_path.read_bytes()
    cfg=json.loads(raw)
    opened=[]
    def guard(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if p.suffix in {'.parquet','.gz','.zip','.npz','.arrow'} or p.name in {
                'production_result.json','comparison_ticket.json','commit.json','dependency_windows.json'}:
                opened.append(str(p))
                raise ValueError('PUBLIC_WAVE_CONTROL_FILES_ONLY')
    sys.addaudithook(guard)
    m,code=adapter()
    b=cfg['buckets'];years=cfg['years'];label=cfg['id']
    need(cfg['status']=='PUBLIC_ONLY_NO_ACTUAL_READ_RELEASE' and cfg['effects'] is False
         and cfg['schedule_sha256']==m.SCHEDULE and b==sorted(set(b)) and b
         and all(type(x) is int and x in m.BUCKETS for x in b)
         and all(type(y) is int and y in m.YEARS for y in years)
         and years==sorted(set(years)) and years
         and re.fullmatch('[a-z0-9_]{3,40}',label),'EXACT_PUBLIC_BASE_WAVE')
    need(not {(x,y) for x in b for y in years}&m.OVERLAY,'OVERLAY_REQUIRES_SEPARATE_LANE')
    wave=HERE/label
    wave.mkdir()
    schedule,inventory,sources=m.inventory()
    loader,_,_,f,_,code_bindings=m.bootstrap(wave,b[0])
    out=[]
    paths=set()
    for x in b:
        inv=inventory[x]
        tree=m.decode(inv['readset']['path'],inv['readset'])
        scope,meter=m.selected_scope(loader,f,tree,inv,x,years,sources)
        _,_,samples=m.anchors(scope,f)(None)
        here=wave/f'bucket_{x:02}'
        here.mkdir()
        saved=m.save(here/'prespecified_scope.json',scope)
        parts=scope['exact_prepared_parts']
        pubs=list(scope['public_reference_pins'].values())
        identifiers={o['path'] for o in parts}
        need(len(identifiers)==len(parts)==scope['expected_file_count'] and paths.isdisjoint(identifiers)
             and scope['expected_read_bytes']==sum(o['bytes'] for o in parts)
             and sum(o['bytes'] for o in pubs)==301548
             and scope['independent_samples']==len(samples) and meter.get('payload',0)==0,
             'EXACT_PREPARED_PLAN_WITHOUT_READ')
        paths.update(identifiers)
        if tuple(years)==m.YEARS:
            need((scope['expected_read_bytes']+sum(o['bytes'] for o in pubs),scope['expected_frame_count'],
                  scope['expected_frame_rows'],len(samples),scope['full_structure_keys'])==(
                   inv['oracle_encoded_upper_bytes'],inv['oracle_frames'],
                   inv['oracle_rows_preclip'],inv['sample_keys'],inv['keys']),'EXACT_A97_16_YEAR_INVENTORY')
        all_jobs={q['year']:q for q in inv['year_jobs']}
        annual=[]
        for y,s in scope['years'].items():
            row=all_jobs[int(y)]
            need(s['full_key_sha256']==row['expected_key_sha256'] and s['full_keys']==row['expected_keys']
                 and row['overlay_keys']==0,'EXACT_A97_FORMAL_FULL_KEY_AXIS')
            annual.append(dict(year=int(y),full_keys=s['full_keys'],full_sha=s['full_key_sha256'],
                 sample_keys=s['sample_keys'],sample_sha=s['sample_key_sha256'],
                 early_no_history_cases=s['early_no_history_cases']))
        out.append(dict(bucket=x,scope=saved,annual=annual,expected_ready_path=str(B101/f'wave_{label}'/here.name/'EXPECTED_READY.json'),
             prospective_original_B101_scope_path=str(B101/f'wave_{label}'/here.name/'prespecified_scope.json'),
             cache_parts=parts,public_references=pubs,prepared_bytes=scope['expected_read_bytes'],
             input_acceptance_scope=scope['input_acceptance_scope'],metadata_io=meter,
             frames=scope['expected_frame_count'],rows_preclip=scope['expected_frame_rows']))
    need(not opened,'NO_PAYLOAD_ATTEMPTS')
    totals=dict(formal_keys=sum(y['full_keys'] for x in out for y in x['annual']),
                 sample_keys=sum(y['sample_keys'] for x in out for y in x['annual']),
                 prepared_files=len(paths),prepared_bytes=sum(x['prepared_bytes'] for x in out),
                 public_reference_bytes=sum(sum(p['bytes'] for p in x['public_references']) for x in out),
                 frames=sum(x['frames'] for x in out),rows_preclip=sum(x['rows_preclip'] for x in out))
    record=dict(status='PUBLIC_A97_WAVE_SCOPE_LOCKED',config=pin(cfg_path,raw),A97_schedule=schedule,
       B101_adapter=code,original_B101_bootstrap=code_bindings,totals=totals,buckets=out,
       proposed_preparation_resources=dict(output=64*MIB,rss=1024*MIB,decoded_arrow=256*MIB,
                                        disk_reserve=8*1024*MIB,threads=2,parallel_buckets=1),
       production_input_body_opens=0,prepared_body_opens=0,formula_calls=0,effects=False,
       pid=os.getpid(),max_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    o=m.save(wave/'PUBLIC_SCOPE_READY.json',record)
    print(json.dumps(dict(pid=os.getpid(),status=record['status'],binding=o,totals=totals),ensure_ascii=False),flush=True)

if __name__=='__main__':
    if len(sys.argv)!=2:
        raise SystemExit('prepare_axes.py ABSOLUTE_OWN_PUBLIC_CONFIG')
    main(sys.argv[1])
