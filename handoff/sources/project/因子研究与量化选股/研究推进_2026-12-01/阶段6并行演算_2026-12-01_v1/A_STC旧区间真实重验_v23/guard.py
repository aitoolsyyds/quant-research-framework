from pathlib import Path
import json,hashlib,importlib.util,sys
from dataclasses import asdict
H=Path(__file__).resolve().parent
STATUS='CONTROLLER_AUTHORIZE_EXACT_ONE_OLD_STC_INTERVAL_TRACE_RECHECK_NO_PRICE_OR_RECURRENCE'
def read_pin(ref):
 p=Path(ref['path']);b=p.read_bytes()
 if len(b)!=ref['bytes']or hashlib.sha256(b).hexdigest()!=ref['sha256']:raise ValueError('PIN_REJECT:'+str(p))
 return b

def check_scope(a,r,purpose,payloads):
 if a['status']!=STATUS:raise ValueError('STATUS_REJECT')
 if purpose!='stage6_existing_STC_interval_export_recheck_only':raise ValueError('PURPOSE_REJECT')
 if a['source_id']!='TALIB::STC'or a['project_version']!='PROJECT_STC_IDEAL_RATIONAL_UNITY_EMA_FIXEDSEED_V1':raise ValueError('SOURCE_VERSION_REJECT')
 if payloads!=a['payloads']or payloads!=r['payloads']or len(payloads)!=1:raise ValueError('EXACT_ONE_PAYLOAD_REJECT')
 if payloads[0]['bytes']!=589158 or Path(payloads[0]['path']).name!='real_history.json':raise ValueError('EXACT_HISTORY_REJECT')
 if a['budgets']!=r['budgets']or a['history_outputs']!=r['history_outputs']or a['history_outputs']!=689:raise ValueError('BUDGET_OR_COUNT_REJECT')
 return True

def preflight():
 c=json.loads((H/'contract.json').read_text())
 for ref in json.loads((H/'READY.json').read_text())['core_files']:read_pin(ref)
 if c['authority']['sha256']!='be719f3b3c83a272259e3acd26e59de62c122b685f0bcf5b4378e222dd10f944':raise ValueError('EXACT_AUTHORITY_PIN_REJECT')
 a=json.loads(read_pin(c['authority']));r=json.loads(read_pin(a['request']));patch=json.loads(read_pin(a['public_patch_manifest']));check_scope(a,r,c['purpose'],a['payloads'])
 for ref in patch['files']:read_pin(ref)
 metadata={Path(ref['path']).name:json.loads(read_pin(ref))for ref in a['metadata_only_pins']}
 old=metadata['delivery_manifest.json'];oldmap={x['path']:x for x in old['files']}
 if oldmap[a['payloads'][0]['path']]!=a['payloads'][0]:raise ValueError('OLD_HISTORY_MANIFEST_REJECT')
 summary=metadata['run_result.json'];assert summary['certified_history_outputs']==689 and summary['missing_prefix_configurations']==5 and summary['certified_real_configurations']==1
 ap=Path(c['stage5_approval']['path']);assert hashlib.sha256(ap.read_bytes()).hexdigest()==c['stage5_approval']['sha256']
 path=Path(c['stage5_reader']);sys.path.insert(0,str(path.parent));s=importlib.util.spec_from_file_location('_stc23_stage5',path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);rd=m.Stage5Reader();decision=rd.read_for_use('TALIB::STC','inReal',purpose='stage6_numeric_validation',**rd.guard_identity(),binding={'fields':['stocks.close']},stage5_approval=c['stage5_approval'])
 if not decision.allowed:raise ValueError('STC_ORIGINAL_ROLE_REJECT:'+decision.code)
 return c,a,r,dict(before_payload=True,controller_authority=c['authority'],actual_STC_role=asdict(decision),hash_binding_not_cryptographic_signature=True)
