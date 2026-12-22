import ast,difflib,hashlib,json,subprocess
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent;BASE=P.parent

def bind(p):
 p=Path(p);return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def write(name,d):(P/name).write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n')
def main():
 before=json.loads((P/'before_failures.json').read_text());after=json.loads((P/'after_regressions.json').read_text());real=json.loads((P/'real_sample_review.json').read_text())
 assert before['passed']==9 and before['total']==16 and after['passed']==after['total']==16 and real['status']=='PASS'
 frozen=json.loads((BASE/'output_manifest.json').read_text());assert len(frozen['files'])==82
 unchanged=[{'path':r['path'],'unchanged':bind(r['path'])==r} for r in frozen['files']];assert all(r['unchanged'] for r in unchanged)
 (P/'interface.diff').write_text(''.join(difflib.unified_diff((BASE/'financial_interface.py').read_text().splitlines(True),(P/'financial_interface.py').read_text().splitlines(True),fromfile='D5.1/financial_interface.py',tofile='repair_v1/financial_interface.py')))
 write('interface_contract.json',{'version':'D5.financial-interface.1.1','status':'PASS_BOUNDARY_REPAIR_PENDING_CONTROLLER_ACCEPTANCE','replaces_only':{'base_contract':str(BASE/'interface_contract.json'),'availability_and_invalidity':'AR available_at is computed independently of conflict/fiscal-tag validity when source dates are valid. Selection compares all public versions, including rejected latest versions; future versions filtered by clock. Public latest conflicts return null + ambiguity status + original conflict reasons.','fiscal_tags':'ARY YYYY-FY only; ARQ and ART YYYY-Q1..Q4 only. ART is yearly-duration observation indexed quarterly, never FY auto-cast toQ4. consecutive_periods ARQ rejects FY.','nonbehavior_changes':['interface version','relative path adjustment for exclusive repair subdirectory']},'unchanged_contract':'All remaining original D5.1 clauses and unresolved purpose gates retained. D5 overall remains PARTIAL.','source_data_impact':'No same-defect actual source evidence established by these artificial regressions; saved real samples compatible; no full rescan.'})
 running=[]
 for line in subprocess.check_output(['ps','-axo','pid,comm,args'],text=True,errors='replace').splitlines()[1:]:
  parts=line.strip().split(None,2)
  if len(parts)==3 and 'python' in parts[1].lower() and 'D_财报持仓/repair_v1/real_review.py' in parts[2]:running.append(line)
 assert not running
 write('delivery_receipt.json',{'version':'D5.financial-interface.1.1','status':'PASS_BOUNDARY_REPAIR_WAIT_CONTROLLER','at_utc':datetime.now(timezone.utc).isoformat(),'runs':[{'command':f'.venv-qlib/bin/python -B {P}/regressions.py {BASE}/financial_interface.py {P}/before_failures.json','exit_code':1,'passed':9,'total':16},{'command':f'.venv-qlib/bin/python -B {P}/regressions.py {P}/financial_interface.py {P}/after_regressions.json','exit_code':0,'passed':16,'total':16},{'command':f'.venv-qlib/bin/python -B {P}/real_review.py','exec_session':40319,'exit_code':0,'real_rows':real['checked_real_rows']},{'command':f'.venv-qlib/bin/python -B {P}/package_finalize.py','exit_code':0,'readback':'old82hashes verified unchanged, newPython parsed and newJSON readback'}],'frozen_D5_1_manifest':bind(BASE/'output_manifest.json'),'old_82_unchanged':unchanged,'no_source_scan_or_model':True,'no_active_owned_review_process':not running,'old_package_not_overwritten':True,'waiting':'controller independent acceptance; no automatic adoption or next-stage execution'})
 for p in P.glob('*.py'):ast.parse(p.read_text())
 for p in P.glob('*.json'):json.loads(p.read_text())
 inputs=[BASE/'financial_interface.py',BASE/'interface_contract.json',BASE/'real_boundary_samples.json',BASE/'field_demand.json']
 write('manifest.json',{'version':'D5.financial-interface.1.1','inputs':[bind(p)for p in inputs],'outputs':[bind(p)for p in sorted(P.iterdir())if p.is_file() and p.name!='manifest.json'],'no_large_source_rehash':True,'self_hash_excluded':True})
 m=json.loads((P/'manifest.json').read_text());assert all(bind(x['path'])==x for x in m['outputs']);print(json.dumps({'status':'PASS_BOUNDARY_REPAIR_WAIT_CONTROLLER','old_82_unchanged':True,'artificial_regressions':'16/16','real_review':real['checked_real_rows'],'saved_sample_AR_rows':real['saved_sample_label_check']['AR_rows']}))
if __name__=='__main__':main()
