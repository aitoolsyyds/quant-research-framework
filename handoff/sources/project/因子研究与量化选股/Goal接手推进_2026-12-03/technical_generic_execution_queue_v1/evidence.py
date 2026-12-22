"""Read-only exact generic-scope evidence checks, reusing the bucket-year collector."""
from pathlib import Path
from types import FunctionType
from collections import Counter
import json,hashlib,sys,ast,importlib.util
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;GEN=GOAL/'technical_generic_scope_execution_v2';PIPE=GOAL.parent/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(GEN));import generic as g
SOURCE=GOAL/'technical_bucketyear_collection_v1/collect.py'
sp=importlib.util.spec_from_file_location('_queue_original_bucketyear_evidence',SOURCE);original=importlib.util.module_from_spec(sp);sp.loader.exec_module(original)
need=original.need;pin=original.pin;checked=original.checked;digest=original.digest

def verify_metadata(item):
 own=Path(item['write_path']);scope=g.verify_binding(own);target=json.loads((own/'TARGETS.json').read_bytes());pre=json.loads((own/'PRESPECIFIED_READY.json').read_bytes())
 need(scope['year']==item['year'] and scope['bucket']==item['bucket'] and scope['component_keys']==item['keys'],'EXACT_QUEUE_SCOPE_BINDING')
 need(len(target['targets'])==item['natives'] and sum(len(x) for x in target['targets'].values())*316==item['keys'],'FULL_NATIVE_TARGET_SCOPE')
 need(pre['sample_cases']==item['sample_cases'] and pre['targets']==pin(own/'TARGETS.json') and pre['target_sha256']==target['target_sha256']==digest(target['targets']),'EXACT_FROZEN_TARGET_SAMPLE_SCOPE')
 return own,scope,target,pre

def verify_expected(item):
 own,scope,target,pre=verify_metadata(item)
 proof=original.phase(own,'scope','expected')
 release=json.loads((own/'PRODUCTION_RELEASE.json').read_bytes());need(release['expected_exit']==proof['exit'],'EXPECTED_NATIVE_WAIT_RELEASE')
 for ref in release['pins']:checked(ref)
 expected=json.loads((own/'EXPECTED_READY.json').read_bytes());wanted=expected['expected_rows']+expected['stc_expected_rows']
 need(expected['status']==f"FROZEN_INDEPENDENT_PRICE_EXPECTED_{item['year']}_BUCKET{item['bucket']}" and expected['before_production'] is True and expected['year']==item['year'] and expected['bucket']==item['bucket'] and expected['component_keys']==item['keys'],'REAL_FROZEN_EXPECTATION_SCOPE')
 need(expected['prespecified']==pin(own/'PRESPECIFIED_READY.json') and expected['target_sha256']==target['target_sha256'],'EXPECTED_TARGET_PREDECLARATION')
 keys={(s['day'],f"SHARADAR:{s['native']}",sid,component) for s in pre['samples'] for sid,component in pre['catalog_components'] if sid in s['source_ids']}
 need(len(keys)==len(wanted)==len({tuple(x['key']) for x in wanted})==pre['sample_cases'] and keys=={tuple(x['key']) for x in wanted},'ALL_DYNAMIC_PRESPECIFIED_COORDINATES')
 for ref in [expected['ordered_dependencies'],expected['read_ledger']]:checked(ref)
 complete,=[r for r in scope['input_controls'] if Path(r['path']).name=='INPUT_COMPLETE.json'];checked(complete)
 input_sha=digest([pin(own/'SCOPE_READY.json'),pin(own/'TARGETS.json'),pin(own/'PRESPECIFIED_READY.json'),pin(own/'EXPECTED_READY.json'),complete,*scope['parts']])
 return own,scope,target,pre,expected,wanted,input_sha,proof

def native_reader(bucket):
 # Only the generic check's scope label differs; all original phase/READY/table checks stay intact.
 raw=SOURCE.read_text();node,=[n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='verify_native'];code=ast.get_source_segment(raw,node)
 old="f'{year}_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED'";new="f'{year}_BUCKET{BUCKET}_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED'"
 need(code.count(old)==1,'EXACT_SCOPE_LABEL_ADAPTATION');code=code.replace(old,new)
 need(code.replace(new,old)==ast.get_source_segment(raw,node),'NO_OTHER_EVIDENCE_CHECK_CHANGE')
 namespace=vars(original)|dict(BUCKET=bucket);exec(compile(code,str(SOURCE)+':generic_check_status_only','exec'),namespace);return namespace['verify_native']

def verify_native(item,native,context=None):
 context=context or verify_expected(item);own,scope,target,pre,expected,wanted,input_sha,proof=context
 need(str(native) in target['targets'],'DECLARED_NATIVE_ONLY')
 record,states=native_reader(item['bucket'])(own,target,scope,expected,wanted,input_sha,native,own)
 return record

def verify_scope(item):
 original.CACHE.clear();context=verify_expected(item);own,scope,target,pre,expected,wanted,input_sha,expected_phase=context
 records=[verify_native(item,int(sid),context) for sid in sorted(target['targets'],key=int)]
 need(sum(r['keys'] for r in records)==item['keys'] and sum(r['samples'] for r in records)==pre['sample_cases'] and len(records)==item['natives'],'FULL_SCOPE_CLOSED_CENSUS')
 states=Counter()
 for record in records:states.update(json.loads(checked(record['ready']).read_bytes())['states'])
 need(sum(states.values())==item['keys'],'FULL_SCOPE_STATE_COUNTS')
 return dict(status='GENERIC_SCOPE_ALL_TARGETS_ORIGINAL_STRUCTURE_AND_FROZEN_SAMPLES_PASSED_NOT_POSTED',bucket=item['bucket'],year=item['year'],keys=item['keys'],natives=len(records),samples=pre['sample_cases'],finite_arithmetic_cases=sum(x['state']=='FINITE' for x in wanted),states=dict(states),expected_phase=expected_phase,expected=pin(own/'EXPECTED_READY.json'),targets=pin(own/'TARGETS.json'),scope=pin(own/'SCOPE_READY.json'),inventory_scope=item['inventory_scope'],records=records,artifact_pins=[v[0] for _,v in sorted(original.CACHE.items())],all_keys_independent_arithmetic=False,full_history_complete=False,formal_increment=0,efficacy_authorized=False,effects=False)

def existing_state(item):
 own=Path(item['write_path'])
 if not own.exists():return 'UNBOUND'
 verify_metadata(item)
 if (own/'EXPECTED_READY.json').exists():verify_expected(item);return 'EXPECTED_VERIFIED'
 # The63/2025 metadata/probe intentionally does not satisfy this expected proof.
 if any((own/p).exists() for p in ['QUOTE_READ_STARTED.json','PRODUCTION_RELEASE.json','native/scope/expected.launch.json','native/scope/expected.exit.json']):return 'INCOMPLETE_OR_FAILED_EXPECTATION_PRESERVE'
 return 'BOUND_METADATA_ONLY'
