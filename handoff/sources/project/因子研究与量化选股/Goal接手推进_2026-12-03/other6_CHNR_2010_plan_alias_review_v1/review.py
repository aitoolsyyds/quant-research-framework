from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;P=G/'other6_CHNR_delta_preparation_v1';Y=G/'other6_CHNR_execution_v2/years/2010';TASK='other39-daily6.CHNR.2010'
def pin(p):p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def check(old,new):
 assert old!=new and old['qual_npz']==new['qual_npz'];indices=[i for i,x in enumerate(old['controls'])if x==old['qual_npz']];assert len(indices)==1;i=indices[0];expected=old|dict(controls=old['controls'][:i]+old['controls'][i+1:]);assert expected==new;restored=new|dict(controls=new['controls'][:i]+[old['qual_npz']]+new['controls'][i:]);assert restored==old;return i

def main():
 oldpath=P/'years/2010/PLAN.json';newpath=Y/'PLAN.json';old,new=doc(oldpath),doc(newpath);position=check(old,new);assert pin(oldpath)!=pin(newpath);candidate=doc(P/'years/2010/EXPECTED_CANDIDATE_V2.json');expected=doc(Y/'EXPECTED_READY.json');assert candidate['plan']==expected['original_expected_plan']==pin(oldpath)and expected['plan']==pin(newpath)and candidate['values']==expected['values']and candidate['samples']==expected['samples']and candidate['source_specs']==expected['source_specs']and candidate['tolerance']==expected['tolerance'];request=doc(Y/'REQUEST.json');assert request['plan']==pin(newpath)and request['independent_ready']==pin(Y/'EXPECTED_READY.json')
 receiptpath=Y/'state/attempts'/TASK/'check-001/receipt.json';receipt=doc(receiptpath);assert receipt['status']=='passed'and receipt['complete']is True;ready=doc(Y/'outputs/real_first/RESULT_READY.json');assert ready['keys']==1512 and ready['request']==pin(Y/'REQUEST.json');settled=[]
 for phase in ['compute','check']:
  base=Y/'state/attempts'/TASK/(phase+'-001');exit=doc(base/'exit.json');assert type(exit['native_exit'])is int and exit['native_exit']==exit['supervisor_exit']==0 and exit['reason']is None and exit['phase']==phase and set(exit['proofs'])=={'worker_launched','adapter_launched','worker_completed'}
  for ref in exit['proofs'].values():assert pin(ref['path'])==ref
  settled.append(dict(phase=phase,exit=pin(base/'exit.json'),proofs=exit['proofs']))
 # Cheap counterexamples reject self aliases and any non-control/value/source alteration.
 for x,y in [(old,old),(new,new),(old,new|dict(output_keys=1518)),(old,new|dict(qual_npz=old['calendar']))]:
  try:check(x,y)
  except AssertionError:pass
  else:raise AssertionError('NEGATIVE_PLAN_ALIAS_ACCEPTED')
 paths=[oldpath,newpath,Y/'PLAN_CONTROL_ALIAS.json',Y/'EXPECTED_READY.json',Y/'REQUEST.json',Y/'ADOPTION.json',Y/'ORACLE_ADMISSION.json',Y/'config.json',Y/'policy.json',Y/'RELEASE.json',receiptpath,Y/'outputs/real_first/RESULT_READY.json',P/'years/2010/EXPECTED_CANDIDATE_V2.json',P/'years/2010/PROJECTION.json',P/'years/2010/SAMPLES.json',P/'ROOT_DELTA_SCOPE_ACCEPTANCE.json',H/'review.py']
 for item in ready['partitions']:paths.append(Path(item['pin']['path']))
 refs=[pin(p)for p in paths];out=dict(status='INDEPENDENT_ORIGINAL_OLD_NEW_PLAN_DIFF_AND_TRUE_PASSED_SCOPE_EVIDENCE_NOT_ROOT_ADOPTION',old_plan=pin(oldpath),new_plan=pin(newpath),only_difference=dict(json_path='/controls',operation='remove_redundant_binary_alias',original_list_index=position,ref=old['qual_npz']),inverse_restores_old_exact=True,all_other_fields_exact=True,expected_values_unchanged=True,known_bad_sidecar_preserved=pin(Y/'PLAN_CONTROL_ALIAS.json'),known_bad_sidecar_not_used_as_proof=True,keys=1512,original_fixed_samples=72,states=ready['states'],receipt=pin(receiptpath),comparison=receipt['comparison'],observed=receipt['observed'],settled=settled,pins=refs,negative_tests=4,formal_credit=0)
 (H/'REVIEW.json').write_text(json.dumps(out,indent=2));print(json.dumps(dict(keys=1512,states=ready['states'],comparison=receipt['comparison'],observed=receipt['observed'],oldplan=pin(oldpath),newplan=pin(newpath)),ensure_ascii=False))
if __name__=='__main__':main()
