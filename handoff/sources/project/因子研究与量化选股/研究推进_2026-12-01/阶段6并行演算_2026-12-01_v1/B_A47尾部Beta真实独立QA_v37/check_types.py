from pathlib import Path
import json,hashlib,math,os
H=Path(__file__).resolve().parent;A=H.parent/'A_REAL尾部Beta共享接入_v47';p=A/'recovery_v5/beta_REAL.json'
b=p.read_bytes();sha=hashlib.sha256(b).hexdigest();man=json.loads((A/'delivery_manifest.json').read_text());pin=next(x for x in man['files']if x['path']==str(p));assert len(b)==pin['bytes']and sha==pin['sha256'];rows=json.loads(b)
def valid(r):
 if type(r['permaticker'])is not int or r['permaticker']<=0:return False
 if r['value']is None:return r['intercept']is None and r['status']=='NATIVE_LT72_VALID_PAIRS'
 return type(r['value'])is float and type(r['intercept'])is float and math.isfinite(r['value'])and math.isfinite(r['intercept'])and r['status']=='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT'
assert all(valid(r)for r in rows)
fixture=dict(rows[0]);fixture.update(permaticker=True);assert not valid(fixture)
fixture=dict(rows[0]);fixture.update(value=True,intercept=0.,status='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT');assert not valid(fixture)
fixture=dict(rows[0]);fixture.update(value=None,intercept=None,status='NATIVE_LT72_VALID_PAIRS');assert valid(fixture)
r={'status':'PASS2590_STATIC_TYPE_PLUS3_ARTIFICIAL_NEGATIVES','PID':os.getpid(),'actual_exit':0,'typed_rows':len(rows),'current_output_additional_read_bytes':len(b),'additional_manifest_metadata_bytes':(A/'delivery_manifest.json').stat().st_size,'source_input_reads':0,'pin':{'path':str(p),'bytes':len(b),'sha256':sha},'fixture_origin':'ARTIFICIAL_MUTATIONS_NOT_REAL_RESULTS'};(H/'type_checks.json').write_text(json.dumps(r,ensure_ascii=False,indent=2));print('PASS_TYPED2590',os.getpid())
