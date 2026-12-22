from pathlib import Path
from datetime import date,datetime,timezone
import json,sys,copy,importlib.util
sys.dont_write_bytecode=True
from run_real import validate_quote,COLUMNS
H=Path(__file__).resolve().parent
base={k:None for k in COLUMNS};base.update(date=date(2020,12,31),native_security_id=1,security_id='SHARADAR:1',open=10.,close=10.,field_issue_mask=0,open_purpose_quality_ready=True,close_purpose_quality_ready=True,open_finite_domain_ready=True,close_finite_domain_ready=True,bar_close_at=datetime(2020,12,31,21,tzinfo=timezone.utc),assumed_available_at=datetime(2021,1,4,21,tzinfo=timezone.utc),source_snapshot_id='fixture',source_file_id='fixturefile',parquet_physical_ordinal=0,source_row_group=0,source_row_offset=0,native_key_state='FIXTURE_ONLY',origin='REAL',availability_model_id='fixturemodel',unit_version='fixtureunit')
args=('fixture','fixturefile','fixtureunit','fixturemodel',base['bar_close_at'],base['assumed_available_at'],{'SHARADAR:1'});assert validate_quote(base,*args);cases=['valid_artificial_contract_row']
for name,change in [('lateclock',{'assumed_available_at':datetime(2021,1,5,21,tzinfo=timezone.utc)}),('falseearly',{'assumed_available_at':base['bar_close_at']}),('wrongnative',{'security_id':'SHARADAR:2'}),('wrongunit',{'unit_version':'WRONG'}),('actualtime',{'published_at':base['bar_close_at']}),('label',{'future_label':1}),('falsequality',{'open_purpose_quality_ready':False})]:
 bad=base|change
 try:validate_quote(bad,*args)
 except ValueError:cases.append(name)
 else:raise AssertionError(name)
bad=base|{'close':0.,'close_finite_domain_ready':False};assert validate_quote(bad,*args)is False;cases.append('zero_price_retained_invalid')
# Actual guard metadata only; no price/input cache read.
p=H.parent/'C_Qlib_Formulaic计算实现_v2/dispatcher.py';s=importlib.util.spec_from_file_location('033_test_actual_guard',p);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);c=m.Calculator();c._guard(c.request('FORMULAIC101:033'));assert len(c.decisions)==2
cfg=c.policy['stage5'];approval={k:cfg['approval'][k]for k in ['path','sha256']};d=c.reader.check_use('FORMULAIC101:033','O',purpose='stage6_numeric_validation',**c.reader.guard_identity(),binding={'fields':['stocks.closeadj']},stage5_approval=approval);assert not d.allowed
(H/'entry_test_result.json').write_text(json.dumps({'status':'PASS_ARTIFICIAL_ENTRY_AND_ACTUAL_METADATA_GUARD','cases':cases,'actual_valid_guards':c.decisions,'actual_wrong_field_guard':{'allowed':d.allowed,'code':d.code},'price_cache_body_reads':0,'real033_computed':False,'fixture_rows_not_REAL_observation_claims':True},ensure_ascii=False,indent=2)+'\n');print('entry fixtures',len(cases),'actual2role guards +wrongfield rejected;pricebody0')
