"""Metadata/ownership negatives through actual combined AST, no original annual call."""
from combine import *
from binding import v2
import json
from types import SimpleNamespace
PIPE=G.parent/'本地自动流水线_2026-12-03';sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
V1=G/'technical_private_publisher_candidate_v1';sys.path.insert(0,str(V1));from test_support import codec
c=codec();cp=G/'technical_private_publisher_candidate_v3/actual_fixture_final/copied_catalogue/SEALED_CATALOGUE_V3.json';from binding import parse_blob
co=p.control(p.pin(cp));cat=load_catalogue(c,dict(manifest=p.pin(cp).ref(),identity=v2.identity(cp),blobs=tuple(parse_blob(b)for b in co['blobs'])));case=json.loads((H/'PRODUCTION_CONVERSION_RESULT.json').read_text())['reports'][0];inv=p.control(p.Pin.parse(case['invocation']));req=p.control(p.Pin.parse(inv['request']));out=Path(inv['out']);targets={int(k):v for k,v in inv['targets'].items()};checks=[]
annual=PIPE/'technical_adapter/price265_full_native_adapter_v1/annual.py';node=next(n for n in ast.parse(annual.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='run');ns={};exec(compile(ast.Module(body=[node],type_ignores=[]),str(annual),'exec'),ns)
ens={'read_committed':compact.read_committed};entrypath=PIPE/'technical_adapter/price265_full_native_adapter_v1/entry.py';node=next(n for n in ast.parse(entrypath.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='check_product');exec(compile(ast.Module(body=[node],type_ignores=[]),str(entrypath),'exec'),ens)
def make():return bind(ns['run'],SimpleNamespace(**ens),Reader(compact),WireBook,codec=c,owner_ref=case['owner'],plan_ref=case['plan'],writer=case['writer'],catalogue=cat,policy_ref=case['policy'],invocation_ref=case['invocation'])
for name,changes,reason in [('wrong_scope_request',dict(req=req|dict(unplanned=True)),'PRE_ANNUAL_EXACT_REQUEST'),('wrong_target_geometry',dict(targets={next(iter(targets)):['1900-01-01']}),'PRE_ANNUAL_APPOINTMENTS_TARGET_GEOMETRY'),('wrong_output',dict(out=H/'unowned'),'PRE_ANNUAL_EXACT_OUTPUT')]:
    run,checker,proof=make();args=dict(req=req,out=out,appointments=inv['appointments'],targets=targets);args.update(changes)
    try:run(**args)
    except ValueError as e:p.need(str(e)==reason,'EXACT_PRE_ORIGINAL_ANNUAL_REJECTION');checks.append(dict(check=name,error=str(e)))
    else:raise AssertionError('NO_REJECTION')
    p.need(checker.check_product.__code__ is ens['check_product'].__code__,'ORIGINAL_INDEPENDENT_CHECK_CODE_UNCHANGED')
# Valid invocation while owner leased must reject before original run/runtime.
held=OwnedCodec(c,owner_ref=case['owner'],plan_ref=case['plan'],writer=case['writer'],catalogue=cat,policy_ref=case['policy']);run,_,_=make()
try:run(req,out,appointments=inv['appointments'],targets=targets)
except BlockingIOError:checks.append(dict(check='second_lease_pre_annual',error='BlockingIOError'))
else:raise AssertionError('LEASE_BYPASS')
finally:held.close()
# New commit creation always exclusive, even with read-only member payloads.
commit=Path(case['commit']['path']);before=p.pin(commit)
try:v2.save(commit,{'wrong':'overwrite'})
except FileExistsError:checks.append(dict(check='existing_COMMIT_refused',error='FileExistsError'))
else:raise AssertionError('COMMIT_OVERWRITE')
p.need(p.pin(commit)==before,'OLD_COMMIT_UNCHANGED');p.need(not(H/'unowned').exists(),'NO_UNOWNED_OUTPUT')
v2.save(H/'FIXTURE_RESULT.json',dict(status='COMPOSED_AST_PRE_ANNUAL_SCOPE_LEASE_AND_COMMIT_NEGATIVES_PASSED',checks=checks,real_annual_calls=0,factor_calls=0,original_check_code_object_unchanged=True));print(json.dumps(dict(status='PASS_METADATA_FIXTURES',checks=len(checks),factor_calls=0)))
