"""Read-only binding of the issued A106 adoption to the B119 planning receipt."""
from pathlib import Path
from hashlib import sha256
import json
import os
import sys

HERE=Path(__file__).resolve().parent
def exact(p,max_bytes=2**20):
    p=Path(p)
    if p!=p.resolve() or p.suffix!='.json' or p.stat().st_size>max_bytes:
        raise ValueError('CONTROL_PATH_ONLY')
    data=p.read_bytes()
    return json.loads(data),dict(path=str(p),bytes=len(data),sha256=sha256(data).hexdigest())
idx,index=exact(sys.argv[1])
assert (index['bytes'],index['sha256'])==(15536,sys.argv[2])
p,_=exact(HERE/'comparison_release_template.json')
axes,axis_ref=exact(HERE/'axis_receipt_32_years.json')
assert p['axis_receipt']==axis_ref
template=p['controller_index_template']
for k in ('archive','A104_manifest','wave_plan','wave_plan_manifest','wave_config','keys','samples',
          'bucket_independent_expected_ready','bucket_independent_input_acceptance','bucket_independent_oracle_release'):
    assert idx[k]==template[k],k
assert idx['status']=='A101_EXACT_WAVE_JOBS_RELEASED' and idx['comparison']==p['configure_if_adopted']
jobs={(x['bucket'],x['year']):x for x in idx['releases']}
assert len(idx['releases'])==len(jobs)==len(axes['annual'])==32
checked=[]
for a in axes['annual']:
    b,y=a['bucket'],a['year']
    j=jobs[b,y]
    rel,pin=exact(j['path'])
    assert pin=={k:j[k] for k in ('path','bytes','sha256')}
    assert rel['bucket']==b and rel['year']==y and rel['real_factor_execution_released'] is True
    assert rel['efficacy_started'] is False and rel['stop_before_efficacy'] is True
    assert rel['expected_keys']==j['keys']==a['full_keys'] and rel['batch_key_sha256']==a['full_sha']
    assert rel['independent_expectations_sha256']==a['expected_ready']['sha256']
    assert rel['independent_numeric_samples']==a['sample_keys'] and rel['batch_plan']==a['planned']['plan']
    assert rel['independent_input_acceptance_sha256']==idx['bucket_independent_input_acceptance'][str(b)]['sha256']
    assert rel['run_path']==a['planned']['run_path'] and all(rel[k]==v for k,v in a['planned']['builds'].items())
    checked.append(dict(bucket=b,year=y,release=pin,full_key_sha256=a['full_sha'],sample_key_sha256=a['sample_sha']))
receipt=dict(status='ISSUED_A106_INDEX_MATCHES_B119_EXACT_32',pid=os.getpid(),index=index,
             axes=axis_ref,annual=checked,production_body_opens=0,numeric_comparison_calls=0,effects=False)
dest=HERE/'issued_adoption_control_receipt.json'
with dest.open('x',encoding='utf-8') as o:
    json.dump(receipt,o,ensure_ascii=False,sort_keys=True,indent=2)
    o.write('\n')
print(receipt['status'],receipt['pid'],len(checked),flush=True)
