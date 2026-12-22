"""Metadata-only independent handoff checks;no realdata/calculate execution."""
from pathlib import Path
import hashlib,json,ast
D=Path(__file__).resolve().parent
c=json.loads((D/'binding_contract.json').read_text());b=json.loads((D/'bindings_533.json').read_text());h=json.loads((D/'held_destinations.json').read_text());r=json.loads(Path(c['registry']['path']).read_text());ids={x['source_id']for x in r if x['numerical_validation_data_readiness_proposal']['status'].startswith('PROPOSED_')}
assert len(b)==533 and {x['source_id']for x in b}==ids and len(h)==620 and len({x['source_id']for x in b+h})==1153
assert sum(x['state']=='BOUND_FINITE_ARTIFICIAL_ONLY'for x in b)==1 and next(x for x in b if x['state']=='BOUND_FINITE_ARTIFICIAL_ONLY')['source_id']=='TALIB::RSI'
for ref in [c[k]for k in ['approval','registry','reader','kernel']]+list(c['reference'].values()):
 p=Path(ref['path']);assert p.stat().st_size==ref['bytes'] and hashlib.sha256(p.read_bytes()).hexdigest()==ref['sha256']
# Aplan is observed metadata only,not silently anaccepted533executionregistry.
plan=json.loads(Path(c['A_specs_observation']['path']).read_text());assert len(plan)==533 and {x['source_id']for x in plan}==ids
p=next(x for x in plan if x['source_id']=='TALIB::RSI');assert p['source_version']==c['source_version'] and p['required_fields']==['stocks.close'];assert not c['A_plan_adopted_by_this_component']
tests=json.loads((D/'test_result.json').read_text());assert tests['status']=='PASS_ARTIFICIAL_DISPATCHER_AND_REAL_GUARD_ONLY' and tests['raw_data_reads']==0 and not tests['paid_read_attempts'] and tests['mathematical_finite_outputs_compared_C_and_Fraction']==296
out=json.loads((D/'artificial_outputs.json').read_text());assert len(out)==64 and all(x['origin']=='ARTIFICIAL' and x['score']is None and x['direction']is None and x['availability_basis']=='artificial_declared_clock' for x in out)
assert all((x['raw_value']is not None)==(x['value_status']=='VALID')for x in out)
result={'status':'PASS_BINDINGS_AND_ARTIFICIAL_DELIVERY_READBACK','ready533_exactIDs':True,'onebound_RSI_only':True,'all620_other_destinations_retained':True,'A533IDs_and_RSIexactversion_fields_match':True,'all533_Arecipes_adopted':False,'oldkernels_and_reference_bindings_unchanged':True,'artificial_row_keys':64,'rawdata_body_reads':0,'only_artificial_execution_accepted':True}
(D/'delivery_readback.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
