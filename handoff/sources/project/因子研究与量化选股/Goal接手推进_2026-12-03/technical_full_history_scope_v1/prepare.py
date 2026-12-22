from pathlib import Path
import json,hashlib
import numpy as np
HERE=Path(__file__).resolve().parent;BASE=HERE.parent.parent
PLAN=BASE/'本地自动流水线_2026-12-03/technical_adapter/price_production/annual_full_plan.json'
def checked(ref):
 p=Path(ref['path']);raw=p.read_bytes();assert hashlib.sha256(raw).hexdigest()==ref['sha256'];assert ref.get('bytes',len(raw))==len(raw);return raw
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def main():
 original=json.loads(PLAN.read_text());adopted=json.loads(checked(original['root_refs'][0]));assert adopted['technical_component_keys']==3243359220
 years=[];total=0;positions=0
 for row in original['years']:
  idx=json.loads(checked(row['mask_index']));assert idx['origin']=='REAL_NATIVE_PREPARED_QUALIFICATION_ONLY' and idx['exact_native_axis_count']==21052
  assert idx['state_codes']=={'ELIGIBLE':1,'EXCLUDED':0,'UNKNOWN':2} and idx['observation_year']==row['year']
  checked(row['mask_immutable_npz'])
  with np.load(row['mask_immutable_npz']['path'],allow_pickle=False) as a:
   state=a['state'];native=a['native'];dates=a['date'].tolist();assert state.shape==(row['observations'],21052) and len(set(native.tolist()))==21052
   assert dates==[x['date'] for x in idx['dates']]==[x['decision_session'] for x in idx['appointments']]
   assert set(np.unique(state).tolist())<={0,1,2}
   for i,meta in enumerate(idx['dates']):
    assert {label:int(np.sum(state[i]==code)) for label,code in idx['state_codes'].items()}==meta['counts']
   mask=state==1;counts=mask.sum(axis=0);assert int(counts.sum())==row['eligible'] and row['eligible']*316==row['keys']
   observations=[x['observation_session'] for x in idx['appointments']];assert observations==sorted(set(observations)) and all(x.startswith(row['year']) for x in observations)
   jobs=[]
   for j in np.flatnonzero(counts):
    selected=[observations[i] for i in np.flatnonzero(mask[:,j])];wire=json.dumps(selected,separators=(',',':')).encode()
    jobs.append(dict(native=int(native[j]),observations=len(selected),component_keys=316*len(selected),observation_dates_sha256=hashlib.sha256(wire).hexdigest(),date_projection='Select same column ELIGIBLE rows from pinned roster,then appointments.observation_session;not decision session'))
  assert sum(x['component_keys'] for x in jobs)==row['keys']
  payload=dict(year=row['year'],qualification_array=row['mask_immutable_npz'],qualification_index=row['mask_index'],jobs=jobs,execution_registered=False,independent_samples_frozen=False,price_input_qa_complete=False,efficacy_authorized=False,effects=False)
  file=HERE/(row['year']+'.json');file.write_text(json.dumps(payload,ensure_ascii=False,separators=(',',':'))+'\n')
  years.append(dict(year=row['year'],native_years=len(jobs),eligible_security_days=row['eligible'],component_keys=row['keys'],observations=row['observations'],scope=pin(file)));total+=row['keys'];positions+=row['eligible']
 assert total==original['full_keys']==3243359220 and sum(x['observations'] for x in years)==4024
 result=dict(status='FULL16_YEAR_EXISTING_QUALIFICATION_PROJECTED_NOT_EXECUTION_RELEASE',planned_keys=total,qualified_security_observations=positions,native_years=sum(x['native_years'] for x in years),observations=4024,years=years,original_plan=pin(PLAN),qualification_adoption=original['root_refs'][0],qualification_recomputed=False,price_reads=0,factor_calls=0,formal_credit=0,current44_outputs_preserved=True,not_ready=['Full-scope price carrier/adoption and schema/value QA','Namespace2 overlays for27/30 in2024-2025','Prespecified independent numeric/state samples and checker binding','Unique output ownership and accepted-result exclusion'],efficacy_authorized=False,effects=False)
 (HERE/'SCOPE_READY.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items() if k not in ['years','original_plan','qualification_adoption']},ensure_ascii=False))
if __name__=='__main__':main()
