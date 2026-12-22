import json,copy
from pathlib import Path
from budget_gate import exact_delta,GateError
p=Path(__file__).resolve().parent;c=json.loads((p/'budget_contract.json').read_text());r=json.loads(Path(c['authority']['path']).read_text());assert exact_delta(r,c)
checks={'actual_supplement_exact_delta':True}
for name,value in [('status','OLD'),('new_total_logical_file_transfer_bytes_cap',100663296),('base_authority',{})]:
    bad=copy.deepcopy(r);bad[name]=value
    try:exact_delta(bad,c)
    except GateError:checks[name+'_rejected']=True
    else:raise AssertionError(name)
(p/'test_result.json').write_text(json.dumps({'status':'PASS','checks':checks,'source_body_reads':0},indent=2)+'\n');print('PASS',len(checks))
