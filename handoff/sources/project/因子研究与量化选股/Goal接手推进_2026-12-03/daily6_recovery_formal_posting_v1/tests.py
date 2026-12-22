"""Actual recovery evidence readback and original changes() over memory-only three buffers."""
import ast,copy,json
import post as P

def main():
 plan=P.plan();fn,ns,_=P.assembled();L=P.original.L;S=P.original.S
 # Reverse every private binding; original main including writer/recover/commit remains exact.
 restored=copy.deepcopy(fn);restored.body=[n for n in restored.body if not(isinstance(n,ast.Assign)and any(isinstance(t,ast.Subscript)and isinstance(t.value,ast.Name)and t.value.id=='record'and isinstance(t.slice,ast.Constant)and t.slice.value=='recovery'for t in n.targets))]
 for n in ast.walk(restored):
  if isinstance(n,ast.Constant)and n.value==56640:n.value=70410
  if isinstance(n,ast.Name)and n.id=='RECOVERY':n.id='HERE'
  if isinstance(n,ast.Constant)and n.value=='outputs/merged/RESULT_READY.json':n.value='outputs/real_first/RESULT_READY.json'
 original=next(n for n in ast.parse(P.SOURCE.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='main');assert ast.dump(restored)==ast.dump(original)
 ch=next(n for n in fn.body if isinstance(n,ast.FunctionDef)and n.name=='changes');ns.update(evidence=plan['evidence'],rp=P.H/'ROOT_ACCEPTANCE.json');exec(compile(ast.Module(body=[ch],type_ignores=[]),'<exact_original_changes_memory_only>','exec'),ns);changes=ns['changes'];AX=P.original.AXIS
 progress={AX:dict(planned_keys=61582770,accepted_keys=100000,accepted_bucket_years=3,percent=0),'OTHER_MILESTONE':dict(accepted=True,keys=17)};state=dict(raw={L.PROGRESS:L.wire(progress),L.EVENTS:b'{"event":"UNRELATED","task_id":"legacy"}\n',L.INDEX:b'ORIGINAL_FISCAL_INDEX_UNCHANGED_BYTES\n'})
 added,after=changes(None,state,[]);assert added==[P.TASK]and after[L.INDEX]==state['raw'][L.INDEX];now=json.loads(after[L.PROGRESS]);assert now[AX]['accepted_keys']==156640 and now[AX]['accepted_bucket_years']==4 and now['OTHER_MILESTONE']==progress['OTHER_MILESTONE'];assert changes(None,{'raw':after},[])==([],{})
 bad=ns.copy();bad['evidence']=plan['evidence']|dict(sha256='DIFFERENT');exec(compile(ast.Module(body=[ch],type_ignores=[]),'<original_collision_rejection>','exec'),bad)
 try:bad['changes'](None,{'raw':after},[])
 except AssertionError:pass
 else:raise AssertionError('EVIDENCE_DRIFT_NOT_REJECTED')
 result=dict(status='PASS_REAL_RECOVERY_PROOF_AND_MEMORY_ONLY_ORIGINAL_TRANSACTION_CHANGES',plan=plan,original_main_reverse_ast_exact=True,original_writer_recover_commit_before_replace_unchanged=True,actual56640_structure72_samples_proof_recollected=True,once_only_56640_keys_one_bucketyear=True,replay_noop=True,evidence_drift_rejected=True,fiscal_index_byte_identical=True,unrelated_milestone_unchanged=True,formal_ledger_written=False)
 with(P.H/'TEST_RESULT.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
 print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
