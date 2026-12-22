"""Additional adapter metadata and export boundaries. No paid input body or feature math."""
from pathlib import Path
from decimal import Decimal
from fractions import Fraction
import hashlib,json,importlib.util,sys
from api import checked,Registry
from worker import row,module
from stc_adapter import endpoint
H=Path(__file__).resolve().parent;checks=[]
def rejects(name,fn):
 try:fn()
 except (ValueError,AssertionError,TypeError)as e:checks.append(dict(check=name,status='PASS',observed=str(e)));return
 raise AssertionError('UNEXPECTED_ACCEPT:'+name)
p=H/'fixtures/content_pin_same_size.bin';p.parent.mkdir(exist_ok=True);p.write_bytes(b'abc');binding=dict(path=str(p),bytes=3,sha256=hashlib.sha256(b'abc').hexdigest());checked(binding);p.write_bytes(b'xyz');rejects('same_size_content_drift',lambda:checked(binding))
rt=dict(_sid='ARTIFICIAL:export-fixture',_source_version='ARTIFICIAL-fixture-v1',parameters={},project_version='ARTIFICIAL-v1',_input_manifest_sha256='a'*64,route_id='b'*64);cfg=dict(version='ARTIFICIAL-v1',score_at='2021-01-04T21:00:00+00:00',period='202012')
for v in [float('nan'),float('inf'),Decimal('NaN'),Decimal('Infinity')]:
 result=row(rt,cfg,'SHARADAR:1',v,'VALID');assert result['raw_value']is None and result['value_status']=='HELD_NONFINITE_SOURCE_OUTPUT';checks.append(dict(check='nonfinite_export_'+str(v),status='PASS'))
for v in [0,0.0,Decimal('-0')]:
 result=row(rt,cfg,'SHARADAR:1',v,'VALID');assert result['raw_value']is not None and result['value_status']=='VALID';checks.append(dict(check='zero_is_not_NULL_'+str(type(v)),status='PASS'))
rejects('future_feature_dependency',lambda:row(rt,cfg,'SHARADAR:1',1,'VALID',available='2021-01-04T21:00:01+00:00'))
k=module('_fixture_STC_bound',H.parent/'A_STC有理目标与分支证书_v11/kernel.py');rejects('STC_wrong_precision',lambda:endpoint(dict(state='CERTIFIED',outputs=[k.Bound(0,0,128)])))
v,state,proof=endpoint(dict(state='RANGE_BRANCH_UNCERTIFIED',outputs=[],failed_output_ordinal=67,unresolved_range=dict(lo='-1',hi='1',scale_power2=256)));assert v is None and state=='HOLD_UNCERTIFIED_RANGE';checks.append(dict(check='STC_uncertain_range_no_value',status='PASS'))
r=Registry();stc=r.data['records']['TALIB::STC'];assert all(x['project_version']=='PROJECT_STC_IDEAL_RATIONAL_UNITY_EMA_FIXEDSEED_V1'for x in stc['routes']);checks.append(dict(check='STC_only_named_accepted_project',status='PASS'))
sys.path.insert(0,str(H.parent.parent/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'))
read=module('_metadata_only_actual_S5',H.parent.parent/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py').Stage5Reader();identity=read.guard_identity();approval=H.parent.parent.parent/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';ap=dict(path=str(approval),sha256=hashlib.sha256(approval.read_bytes()).hexdigest())
for sid,role,binding in [('OSAP:2026.10:Price','prc',dict(fields=['stocks.close'])),('OSAP:2026.10:VolumeTrend','vol',dict(fields=['stocks.close']))]:
 answer=read.check_use(sid,role,purpose='stage6_numeric_validation',**identity,binding=binding,stage5_approval=ap);assert not answer.allowed;checks.append(dict(check='actual_stage5_wrong_field_'+sid,status='PASS',code=answer.code))
out=dict(status='PASS',checks=checks,count=len(checks),fixture_only=True,paid_data_body_reads=0,real_factor_calls=0,raw_fixture_rows_not_part_of_case_counts=True);(H/'metadata_safety_result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(out['status'],out['count'])
