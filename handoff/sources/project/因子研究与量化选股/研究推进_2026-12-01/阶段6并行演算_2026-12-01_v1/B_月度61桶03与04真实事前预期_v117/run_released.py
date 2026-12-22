"""Execute the six already released phases using the frozen B101 CLI."""
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import subprocess
import sys

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
CTL = NUM.parents[1]/'中控/新中控接手_2026-12-01'
B101 = NUM/'B_MONTH61后续60桶通用独立预期准备_v101'
INDEX = CTL/'B117月度61桶03与04事前独立预期放行索引_v1.json'
INDEX_SHA = '5c6107ee5dbaa239423e8dd1e743e23426572cff3428a2002772df62369034c6'
PHASES = {'input':'verified_input_v1/input_receipt.json',
          'expected':'expected_v1/oracle_receipt.json',
          'readback':'expected_v1/readback_receipt.json'}

def need(ok, why):
    if not ok:
        raise ValueError(why)

def pinned(ref):
    p=Path(ref['path'])
    data=p.read_bytes()
    need(p==p.resolve() and len(data)==ref['bytes'] and sha256(data).hexdigest()==ref['sha256'],
         'PIN_MISMATCH '+str(p))
    return data

def append(record):
    with (HERE/'native_stages.ndjson').open('a',encoding='utf-8') as f:
        f.write(json.dumps(record,ensure_ascii=False,sort_keys=True)+'\n')
        f.flush()
        os.fsync(f.fileno())

def main():
    index = json.loads(pinned(dict(path=str(INDEX),bytes=833,sha256=INDEX_SHA)))
    need(index['status']=='SCOPED_CORRECTNESS_PREPARATION_RELEASE' and index['effects'] is False
         and index['parallel_processes']==1 and len(index['releases'])==2,'EXACT_WAVE_INDEX')
    needs = []
    base = B101/'wave_03_04_public_v116'
    for b, ref in zip((3,4),index['releases']):
        p=Path(ref['path'])
        need(p.parent == CTL,'CONTROLLER_RELEASE_LOCATION')
        spec=json.loads(pinned(ref))
        home=base/f'bucket_{b:02}'
        scope_ref=spec['scope']
        need(spec['bucket']==b and spec['status']=='RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE'
             and spec['phases']==list(PHASES) and spec['effects'] is False
             and spec['original_source_opens'] is spec['production_result_opens'] is False
             and spec['max_parallel_processes']==1 and spec['threads']==2
             and Path(scope_ref['path'])==home/'prespecified_scope.json'
             and Path(spec['adapter']['path'])==B101/'adapter.py','EXACT_SCOPE')
        scope=json.loads(pinned(scope_ref))
        need(spec['control_scope_copied_identically'] is True
             and spec['public_scope_origin']|dict(path=scope_ref['path'])==scope_ref
             and len(spec['prepared_parts'])==12 and scope['years'].keys()=={str(y) for y in range(2010,2026)}
             and spec['prepared_parts']==scope['exact_prepared_parts']
             and spec['public_reference_pins']==scope['public_reference_pins']
             and spec['budgets']==dict(encoded_prepared=scope['expected_read_bytes'],decoded_arrow=2**28,
                 output=2**26,rss=2**30,reserve=8*2**30),'EXACT_RELEASE_LIMITS')
        pinned(spec['adapter'])
        need({x.name for x in home.iterdir()}=={'prespecified_scope.json'},'FRESH_SCOPE_OUTPUT_REQUIRED')
        needs.append((b,ref,home,scope,spec['adapter']))
    need(sum(sc['expected_read_bytes'] for _,_,_,sc,_ in needs)==index['prepared_once_bytes']==109232517
         and sum(sc['independent_samples'] for _,_,_,sc,_ in needs)==index['total_samples']==46848
         and sum(sc['full_structure_keys'] for _,_,_,sc,_ in needs)==index['full_structure_keys']==886452,
         'COMPLETE_RELEASE_TOTALS')
    with (HERE/'native_stages.ndjson').open('x',encoding='utf-8'):
        pass
    print(f'B117 wrapper pid={os.getpid()} buckets=03,04 serial',flush=True)
    append(dict(event='WRAPPER_START',pid=os.getpid(),index_sha256=INDEX_SHA))
    trouble=[]
    for b,ref,home,scope,adapter in needs:
        for phase, leaf in PHASES.items():
            argv=[sys.executable,'-B','-u',adapter['path'],'--'+phase,str(b),ref['path'],ref['sha256']]
            log=HERE/f'bucket_{b:02}_{phase}.log'
            with log.open('xb') as dst:
                process=subprocess.Popen(argv,stdout=dst,stderr=subprocess.STDOUT)
                print(f'B117 bucket={b:02} phase={phase} child_pid={process.pid}',flush=True)
                append(dict(event='START',bucket=b,phase=phase,pid=process.pid,argv=argv,log=str(log)))
                code=process.wait()
            receipt=home/leaf
            record=dict(event='EXIT',bucket=b,phase=phase,pid=process.pid,exit=code,log=str(log),
                receipt_path=str(receipt),receipt_present=receipt.is_file(),
                children_max_rss_bytes=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)
            append(record)
            print(f'B117 bucket={b:02} phase={phase} child_pid={process.pid} exit={code}',flush=True)
            if code or not receipt.is_file():
                trouble.append(record)
                break
    append(dict(event='WRAPPER_EXIT',pid=os.getpid(),exit=int(bool(trouble)),failures=trouble))
    return int(bool(trouble))

if __name__=='__main__':
    raise SystemExit(main())
