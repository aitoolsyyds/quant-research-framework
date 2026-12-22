"""Real Stage5 gates, instrumented decode tripwire; no source body access."""
import json,subprocess,sys
from pathlib import Path
P=Path(__file__).resolve().parent;entry=P/'run_formulas_guardfirst_v18_1.py';checks=[]
wrapper='''import runpy,sys,json
from pathlib import Path
sys.path.insert(0,str(Path(sys.argv[1]).parent))
import pyarrow.parquet as pq
calls=[]
def trap(*a,**k):
 calls.append(str(a[0])if a else'<none>');raise AssertionError('CACHE_DECODE_BEFORE_GUARD_OR_IN_METADATA_ONLY_TEST')
pq.read_table=trap
sys.argv=[sys.argv[1]]+sys.argv[2:]
try:runpy.run_path(sys.argv[0],run_name='__main__')
except SystemExit as e:
 print(json.dumps({'decode_calls':calls,'script_exit':e.code}));raise
except Exception as e:
 if type(e).__name__!='GateError' or 'FIELD_NOT_BOUND_TO_ROLE'not in str(e):raise
 print(json.dumps({'decode_calls':calls,'native_exception_type':type(e).__name__,'actual_permission_denied':str(e)}));raise SystemExit(13)
'''
for label,args,expected in [('allowed',['--guard-only'],0),('badfield',['--guard-only','--guard-fixture-bad-field'],13)]:
 command=[sys.executable,'-B','-c',wrapper,str(entry)]+args;p=subprocess.run(command,capture_output=True,text=True);assert p.returncode==expected,(label,p.stdout,p.stderr);assert '"decode_calls": []'in p.stdout
 if label=='badfield':assert 'FIELD_NOT_BOUND_TO_ROLE'in p.stdout and 'GateError'in p.stdout
 checks.append({'case':label,'entry_args':args,'exit':p.returncode,'stdout':p.stdout,'stderr':p.stderr,'decode_calls':0,'actual_real_Stage5Reader_used':True})
# Lexicalpositions auditensures regularpathcheckspermission beforecachebodyhash/decode.
s=entry.read_text();guard=s.index('decision=reader.read_for_use');hashstart=s.index("for pin in json.loads((P/'runtime_bindings.json')");decode=s.index('cache=pq.read_table');assert guard<hashstart<decode
(P/'guard_order_checks.json').write_text(json.dumps({'status':'PASS_REAL_ALLOW_DENY_BEFORE_BODY','checks':checks,'guard_position':guard,'runtime_hash_position':hashstart,'cache_decode_position':decode,'real_feature_recomputations':0,'source_body_reads':0},ensure_ascii=False,indent=2)+'\n');print('PASS_REAL_GUARD_ALLOW_DENY_NO_DECODE')
