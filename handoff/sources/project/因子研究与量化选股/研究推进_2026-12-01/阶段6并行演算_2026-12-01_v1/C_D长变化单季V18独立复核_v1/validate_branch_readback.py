"""Read already-computed independent results; no financial cache reread."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
import ast,hashlib,json,datetime as dt
H=Path(__file__).resolve().parent;D=H.parent/'D_JKP长变化单季统计算子_v18'
def read(p):return json.loads(p.read_text())
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
source=read(H/'independent_answers.json');observed={(r['source_id'],r['security_id'],r['dimension']):r for r in read(D/'branch_values.json')};diff=[];checks=[]
def expected_state(reason):
    if reason is None:return 'VALID_PROJECT_DIRECT_BRANCH'
    if reason=='NO_ACTIVE_CACHED_REPORT_FOR_AUTHOR_4_18_WINDOW':return 'MISSING_CACHE_DEPENDENCY'
    if reason.startswith('HELD_'):return 'HELD_HELPER_BRANCH'
    if reason.startswith('REJECTED_'):return 'REJECTED_INPUT'
    if reason.startswith(('CACHE_','UNBOUND_')):return 'MISSING_CACHE_DEPENDENCY'
    return 'SOURCE_DEFINED_NULL'
for r in source['branches']:
    key=(r['source_id'],r['security_id'],r['dimension']);o=observed[key];v=r['value'];finite=v is not None
    if finite!=(o['value']is not None):diff.append([key,'finite'])
    if expected_state(r['reason'])!=o['state']:diff.append([key,'state'])
    if (r['reportperiod'],r['count'],r['reason'],dt.datetime.fromisoformat(r['model_at'])if r['model_at']else None)!=(o['reportperiod'],o['calendar_count'],o['reason'],dt.datetime.fromisoformat(o['model_available_at'])if o['model_available_at']else None):diff.append([key,'metadata'])
    if finite:
        if o['exact_rational']is not None:
            if F(v)!=F(o['exact_rational']):diff.append([key,'Fraction'])
        else:
            with localcontext()as ctx:
                ctx.prec=140;expected=Decimal(v);actual=Decimal(o['decimal_value_fullprecision']);delta=abs(expected-actual)
                if delta>Decimal('1e-58')*max(1,abs(expected)):diff.append([key,'SD120vsD80'])
    checks.append(dict(source_id=key[0],security_id=key[1],dimension=key[2],state=expected_state(r['reason']),finite=finite,mean_variance_exact=r['statistics']))
assert len(checks)==24 and not diff,diff
c=read(D/'batch_contract.json');closure=read(Path(c['closure_evidence']['receipt']['path']))
for name in ['authorization','approved_request_bytes']:assert bind(Path(closure[name]['path']))==closure[name]
accepted=read(Path(c['closure_evidence']['controller']['path']));m=Path(c['closure_evidence']['receipt']['path']).parent/'manifest.json';assert bind(m)['sha256']==accepted['manifest_sha256']
# Ordering evidence from the actual frozen executed module, not an API assertion.
tree=ast.parse((D/'run_formulas.py').read_text());decode=[];guards=[]
for node in ast.walk(tree):
    if isinstance(node,ast.Call)and isinstance(node.func,ast.Attribute):
        if node.func.attr=='read_table':decode.append(node.lineno)
        if node.func.attr=='read_for_use':guards.append(node.lineno)
assert decode and guards
save('D_guard_order_check.json',dict(status='OPEN_D_GUARD_AFTER_CACHE_DECODE'if min(decode)<min(guards)else'ORDER_GUARD_PRECEDES_DECODE',frozen_code=bind(D/'run_formulas.py'),cache_decode_lines=sorted(decode),role_guard_lines=sorted(guards),actual_execution_receipt=bind(D/'execution_manualfix.json'),actual_guard_evidence=bind(D/'actual_guard_evidence.json'),limits='Sourcecontrolflowboundtoexecutedreceipt; notOSsyscalltracing. C separatelyobservedguard-beforedecode. NumericalacceptancecannotcertifyDengineeringorder.'))
save('branch_readback_result.json',dict(status='PASS_ALL24_BRANCHES',records=checks,differences=diff,new_financial_cache_decodes=0,extra_source_manifest_authorization_pins_equal=True))
print('PASS_24_BRANCH_READBACK; extra cachedecode0; Dguardafterdecode=',min(decode)<min(guards))
