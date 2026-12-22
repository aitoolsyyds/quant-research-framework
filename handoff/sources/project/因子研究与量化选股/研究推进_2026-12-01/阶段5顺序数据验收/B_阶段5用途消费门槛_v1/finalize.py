from pathlib import Path
import json,hashlib
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;S=H.parent
def load(p):return json.loads(Path(p).read_text())
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def main():
 test=load(H/'test_results.json');assert test['status']=='PASS_METADATA_GUARD_FIXTURES' and test['check_count']==66
 code=bind(H/'use_guard.py');assert code['sha256']=='3ecc1b1885bbf89d679e345544f4597f18e5da56b288c6653415817c09abc715'
 before=load(H/'release_bindings.json')
 assert all(bind(r['path'])['sha256']==r['sha256'] for r in before['inputs'].values())
 contexts=load(H/'context_bindings.json');assert all(bind(r['path'])==r for r in contexts)
 receipt=S.parents[1]/'中控/新中控接手_2026-12-01/用途guard实际调用中控预验_v1.json'
 receiptref=None
 if receipt.exists():load(receipt);receiptref=bind(receipt)
 save('input_readback.json',dict(status='PASS_ALL4_RELEASE_BINDINGS_UNCHANGED',release_inputs=before['inputs'],contexts=contexts,controller_preflight_receipt=receiptref,guard_code=code,source_data_body_reads=0))
 save('change_log.json',dict(at_utc=datetime.now(timezone.utc).isoformat(),authority='controller new stage5 executable purpose gate task',scope='own B guard directory only; no A or frozen source edits',guard_code_changed_since_controller_precheck=False,guard_sha256=code['sha256'],changes=['New stdlib metadata guard over exactA candidate and frozen23role/moneycontracts','Test tempdir narrowed to ownoutput after first cleanly deleted system-temp run; guard unchanged','README/receipt schema/manifest added; no signoff issued'],stage5_signoff_issued=False,A_integration_status='PENDING_CONTROLLER_ACCEPTANCE_AND_A_IMPORT'))
 save('delivery_status.json',dict(status='IMPLEMENTED_SELFTEST_PASS_PENDING_CONTROLLER_FINAL_ACCEPTANCE',guard_version='stage5-use-consumption-guard.1',registry_version='stage5-unified14-use-candidate.1',guard=code,tests=66,exhaustive_candidate_requests=test['candidate_exhaustive_requests'],controller_17_case_preflight='reported PASS; receipt bound if available',formal_stage5_acceptance='NOT_ISSUED_HERE',A_integration='NOT_PERFORMED_BY_B',paid_data_body_reads=0,factor_calculations=0,external_models=0,background_processes_started=0,command_exit=0,limits=['metadata/protocol gate, not sandbox or writer-identity verification','reader supplies truthful endpoint/quality/time metadata; not recomputed here','statchecks afterinitial deephash do not certify adversarial same-size/mtime edits','533 selected-role checks do not prove fullrecipes or efficacy']))
 own=[bind(p) for p in sorted(H.iterdir()) if p.is_file() and p.name!='manifest.json']
 save('manifest.json',dict(version='B-stage5-use-consumption-guard-v1',status='FROZEN_PENDING_CONTROLLER_ACCEPTANCE_AND_A_ADOPTION',files=own,file_count=len(own),guard_sha256=code['sha256'],registry_sha256=before['inputs']['registry']['sha256'],stage5_signed=False,A_modified=False,self_excluded=True))
 print(json.dumps(dict(status='PASS_GUARD_DELIVERY',files=len(own),guard_sha256=code['sha256'],checks=66)))
if __name__=='__main__':main()
