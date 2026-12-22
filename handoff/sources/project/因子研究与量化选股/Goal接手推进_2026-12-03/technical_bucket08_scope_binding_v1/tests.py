"""Metadata boundary bindings; no quote payload/oracle/producer calls."""
from pathlib import Path
import json,tempfile
import generic as g
HERE=g.HERE
plan=json.loads((HERE/'PLAN.json').read_bytes());shared=json.loads((HERE.parent/'technical_generic_scope_execution_v2/PLAN.json').read_bytes());assert len(plan['scopes'])==16 and {x['bucket'] for x in plan['scopes']}=={8};assert {x['year'] for x in plan['scopes']}==set(map(str,range(2010,2026)))
assert not ({(x['bucket'],x['year']) for x in plan['scopes']}&{(x['bucket'],x['year']) for x in shared['scopes']});assert plan['keys']==60588576 and plan['sample_cases']==944
for item in plan['scopes']:
 s=json.loads(g.checked(item['inventory_scope']));pre=json.loads(g.checked(s['prespecified']));assert pre['prior_quote_clock_qa'] and pre['before_factor_production'] and not pre['selection_used_quote_values'] and not pre['selection_used_factor_outputs'];assert pre['sample_cases']==4*len(pre['samples']);assert s['clock_input_adoption']==plan['clock_input_adoption'] and s['runtime_ready'] is False
 with tempfile.TemporaryDirectory(dir=HERE,prefix='metadata_fixture_') as folder:
  own=Path(folder);(own/'SCOPE_READY.json').write_text(json.dumps(dict(year=item['year'],bucket=8)));e=g.bound('expected',own);a=g.bound('adapter',own);assert e.PROJECTED_STATUS==f"FROZEN_INDEPENDENT_PRICE_EXPECTED_{item['year']}_BUCKET8" and a.PROJECTED_STATUS==f"{item['year']}_BUCKET8_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED"
result=dict(status='BUCKET8_INCREMENTAL_METADATA_BOUNDARIES_PASSED',scopes=16,keys=60588576,sample_cases=944,disjoint_from960=True,full1024_reconciled=True,prior_quote_clock_qa=True,quote_payload_reads_this_stage=0,oracle_calls=0,producer_calls=0,effects=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
