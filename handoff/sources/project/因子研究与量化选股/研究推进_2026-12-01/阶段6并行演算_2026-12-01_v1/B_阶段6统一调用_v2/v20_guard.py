"""The exact adopted seven-role delta. Must run before selected-cache hash/decode."""
from pathlib import Path
import json

def check(route,reader,approval,*,module,checked,GUARDS):
 contract=json.loads(checked(route['signed_contract']).read_text());folder=Path(route['signed_contract']['path']).parent
 delta=module('_exact_V20_operating_role_gate',folder/'signed_role_delta.py').SignedRoleDelta(contract,reader,approval)
 for binding in route['source_entry']['role_bindings']:
  result=delta.check(route['_sid'],binding['input'],binding['effective_fields'],identity=reader.guard_identity(),**contract['role_delta_scope'])
  GUARDS.append(dict(source_id=route['_sid'],role=binding['input'],fields=binding['effective_fields'],code='ADOPTED_V20_DELTA_AND_ACTUAL_ORIGINAL_STAGE5_QUALIFICATION',before_body=True,before_cache_content_hash=True,evidence=result))
