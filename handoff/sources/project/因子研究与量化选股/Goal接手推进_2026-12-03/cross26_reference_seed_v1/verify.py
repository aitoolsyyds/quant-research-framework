from pathlib import Path
import json,hashlib,io
import numpy as np
HERE=Path(__file__).resolve().parent;request=json.loads((HERE/'REQUEST.json').read_bytes());out=Path(request['out']);plan=json.loads(Path(request['plan']).read_bytes());ready=json.loads((out/'INPUT_READY.json').read_bytes())
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def load(r):assert pin(Path(r['path']))==r;return np.load(io.BytesIO(Path(r['path']).read_bytes()),allow_pickle=False)
exit=json.loads((HERE/'native/reference_seed/prepare.exit.json').read_bytes());launch=json.loads((HERE/'native/reference_seed/prepare.launch.json').read_bytes());assert exit['native_exit']==0 and exit['reason'] is None and exit['pid']==launch['pid'];assert ready['input_only'] and not ready['effects'];refs={Path(r['path']).name:r for r in ready['files']}
for r in ready['files']:assert pin(Path(r['path']))==r
for r in ready['reads']:
 if all(k in r for k in ['path','bytes','sha256']):assert pin(Path(r['path']))=={k:r[k] for k in ['path','bytes','sha256']}
reference=load(refs['reference.npz']);output=load(refs['output.npz']);original=load(plan['output_and_overlap_reference_mask']);assert reference['dates'].tolist()==plan['reference_dates'] and reference['state'].shape==(261,21052);assert set(map(int,np.unique(reference['state'])))<={0,1,2};assert np.array_equal(output['native'],original['native']) and np.array_equal(output['date'],original['date']) and np.array_equal(output['state'],original['state']);assert np.array_equal(reference['native'],original['native'])
index=json.loads(Path(plan['output_first_year_index']['path']).read_bytes());assert pin(Path(plan['output_first_year_index']['path']))==plan['output_first_year_index'];assert output['observations'].tolist()==[x['observation_session'] for x in index['appointments']];decisions=original['date'].tolist();overlap=0
for i,d in enumerate(reference['dates'].tolist()):
 if d in decisions:assert np.array_equal(reference['state'][i],original['state'][decisions.index(d)]);overlap+=1
bootstrap=[d for d in reference['dates'].tolist() if d not in decisions];assert overlap==251 and bootstrap==plan['bootstrap_reference_only']['dates'] and len(bootstrap)==10
proofs=json.loads(Path(refs['proofs.json']['path']).read_bytes());nodes=proofs['nodes'];assert [x['period'] for x in nodes]==reference['dates'].tolist();calendar=json.loads(Path(refs['calendar.json']['path']).read_bytes())['calendar'];cal={x['period_id']:x for x in calendar}
for n in nodes:assert n['complete'] and n['asof_at']==n['known_at']==cal[n['period']]['close_at']
values,counts=np.unique(reference['state'],return_counts=True);record=dict(status='CROSS26_REFERENCE_INPUT261_NODES_FULL_AXIS_AND251_OVERLAPS_VERIFIED_NOT_FACTOR_PRODUCTION',nodes=261,bootstrap_nodes=10,original_decision_overlaps=251,candidates=21052,output_sessions=len(output['date']),state_counts={str(int(k)):int(v) for k,v in zip(values,counts)},reference=refs['reference.npz'],output=refs['output.npz'],proofs=refs['proofs.json'],native_exit=pin(HERE/'native/reference_seed/prepare.exit.json'),strict_historical_pit=False,independent_qualification_arithmetic=False,factor_keys_accepted=0,efficacy_authorized=False,effects=False);(HERE/'ROOT_INPUT_ACCEPTANCE.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in record.items() if k in ['status','nodes','bootstrap_nodes','candidates','state_counts']},ensure_ascii=False))
