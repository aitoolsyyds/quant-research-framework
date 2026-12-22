from pathlib import Path
from unittest.mock import patch
from fixtures import fixture
import component as c
import json,os
H=Path(__file__).resolve().parent;checks=[];orig=Path.read_bytes;reads=[]
def spy(p,*a,**kw):reads.append(str(p));return orig(p,*a,**kw)
def reject(name,fn,expected):
 try:fn()
 except ValueError as e:assert expected in str(e);checks.append(name);return
 raise AssertionError(name)
with patch.object(Path,'read_bytes',spy):
 reject('forbidden_path_before_any_read_bytes',lambda:c.checked(dict(path=str(H/'ARTIFICIAL_NOT_CREATED/dependency_windows.json'),bytes=0,sha256='0'*64)),'FORBIDDEN_OLD_WINDOWS');assert not reads;checks.append('forbidden_zero_read_bytes')
 unknown=H/'ARTIFICIAL_NOT_CREATED/unknown_contract.json';reject('unknown_json_not_scope_authorized',lambda:c.checked(dict(path=str(unknown),bytes=0,sha256='0'*64)),'NOT_AN_EXPLICIT_PUBLIC_CODE_OR_CONTRACT');assert str(unknown)not in reads;checks.append('unknown_body_zero_reads')
 b=c.data()
 for r in b['public_code_pins']:c.checked(r)
 checks.append('all_explicit_public_pins_valid')
 x=fixture();out=c.calculate_batch([c.request(s)for s in ['TALIB::EMA','TALIB::RSI']],x);old=json.loads((H/'artificial_run2/main_checkpoint_ARTIFICIAL.json').read_text());keys=lambda z:{(r['source_id'],r['security_id'],r['period_id'],r['component_id']):r for r in z['rows']};want={k:r for k,r in keys(old).items()if k[0]in['TALIB::EMA','TALIB::RSI']};assert keys(out)==want;checks.append('final_guard_delta_two_sources_eight_rows_exact')
 prior=(H/'development/component_read_order_before_fix.py').read_text();active=(H/'component.py').read_text();a=prior.index('def checked(r):');b=prior.index('@contextmanager',a);aa=active.index('def checked(r):');bb=active.index('@contextmanager',aa);assert prior[:a]==active[:aa]and prior[b:]==active[bb:];checks.append('only_checked_helper_diff_no_math_or_value_change')
r=dict(status='PASS_READ_SCOPE_ORDER_AND_EXPLICIT_PUBLIC_CATALOG_DELTA',PID=os.getpid(),exit_code=0,checks=checks,forbidden_target_reads=0,unknown_json_body_reads=0,main77_replayed=False,legitimate_component_rows=8,REAL=0,effects=0)
p=H/'read_scope_delta_result.json';assert not p.exists();p.write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print('PASS_READ_SCOPE_DELTA',len(checks),r['PID'])
