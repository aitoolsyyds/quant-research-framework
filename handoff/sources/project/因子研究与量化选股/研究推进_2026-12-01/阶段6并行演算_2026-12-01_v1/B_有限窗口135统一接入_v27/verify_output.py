from pathlib import Path
import json,os
H=Path(__file__).resolve().parent;A=H/'artificial_run1';rows=json.loads((A/'feature_rows_ARTIFICIAL.json').read_text());receipt=json.loads((A/'component_receipt_ARTIFICIAL.json').read_text());b=json.loads((H/'bindings.json').read_text());canon=lambda x:json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False);expected={};count=0
for sid,out in receipt['component_diagnostics'].items():
 for r in out['rows']:
  key=(sid,r['security_id'],r['period_id'],r['component_id']);assert key not in expected;expected[key]=r
for x in rows:
 k=(x['source_id'],x['security_id'],x['period_id'],x['component_id']);r=expected.pop(k);request=b['records'][x['source_id']]['component_request'];v=request['source_version'];v=v if type(v)is str else canon(v)
 for a,z in [(x['raw_value'],r['raw']),(x['value_status'],{'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[r['status']]),(x['value_kind'],{'float64':'float','integer':'integer'}[r['scalar_kind']]),(x['signal_available_at'],r['signal_available_at']),(x['latest_input_available_at'],r['latest_input_available_at']),(x['original_definition_version'],v),(x['project_definition_version'],r['project_version']),(x['unit_basis'],r['output_unit']),(x['period_convention'],'YYYYMM')]:assert a==z;count+=1
assert not expected and len(rows)==624
p=H/'output_readback_checks.json';assert not p.exists();p.write_text(json.dumps(dict(status='PASS_SAVED_API_COMPONENT_PROJECTION_EXACT',PID=os.getpid(),exit_code=0,keys=624,fields_checked=count,source_count=135,formula_replays=0,REAL_reads=0),indent=2)+'\n');print('PASS624_PROJECTION',count)
