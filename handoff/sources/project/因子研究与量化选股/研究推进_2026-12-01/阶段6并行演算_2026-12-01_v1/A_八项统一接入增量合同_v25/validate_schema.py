"""Metadata contract compatibility fixture, NOT a calculator or Bengine shim."""
from pathlib import Path
import json
H=Path(__file__).resolve().parent
KEYS={'source_id','source_version','project_version','engineering_patch','parameter_profile','input_basis_profile','clock_profile','scope_profile','component_group','input_manifest_ref','purpose'}
def fixture(source_id):
 rows=json.loads((H/'eight_source_integration_contracts.json').read_text())['records'];r=next(x for x in rows if x['source_id']==source_id);c=json.loads((H/'shared_cache_references.json').read_text())[r['cache_key']]
 return {**{k:r[k]for k in KEYS-{'input_manifest_ref','purpose'}},'input_manifest_ref':c['manifest'],'purpose':'stage6_numeric_validation'}
def validate(request):
 if set(request)!=KEYS:raise ValueError('EXACT_METADATA_SCHEMA')
 rows={x['source_id']:x for x in json.loads((H/'eight_source_integration_contracts.json').read_text())['records']}
 if request['source_id']not in rows:raise ValueError('EXACT_ACCEPTED_EIGHT_SOURCE_ONLY')
 if request['purpose']!='stage6_numeric_validation':raise ValueError('NO_EFFECTS_OR_AUTHOR_EQUIVALENCE')
 canonical=fixture(request['source_id'])
 if request!=canonical:raise ValueError('EXACT_FIXED_ACCEPTED_PROFILE_REQUIRED')
 return dict(metadata_compatible=True,B_adapter_implemented_by_this_validator=False,numeric_execution_authorized=False,payload_reads=0)
