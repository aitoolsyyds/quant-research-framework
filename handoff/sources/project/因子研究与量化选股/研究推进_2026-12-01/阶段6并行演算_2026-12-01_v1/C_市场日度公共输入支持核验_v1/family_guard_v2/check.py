from pathlib import Path
import datetime,hashlib,json
import interface
H=Path(__file__).resolve().parent;OLD=H.parent;B=OLD.parents[2]
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
refs=B/'研究数据/纳斯达克免费数据获取_2026-11-30/raw/references'
paths=[refs/'F-F_Research_Data_Factors_daily_CSV.zip',refs/'F-F_Research_Data_5_Factors_2x3_daily_CSV.zip']
pins={r['path']:r for r in json.loads((OLD/'input_bindings.json').read_text())['before']}
before=[bind(p) for p in paths];assert all(pins[r['path']]==r for r in before)
parsed=[interface.read_public_archive(p,'daily') for p in paths]
results=[]
def call(p,role,**kw):return interface.role_lookup(p,'2020-12-31',role,purpose=kw.get('purpose','retrospective_covariate_qc'),use=kw.get('use','NUMERIC_COVARIATE_QA'))
def reject(name,fun):
 try:fun()
 except ValueError as e:results.append(dict(name=name,status='PASS_REJECT',reason=str(e)))
 else:raise AssertionError(name)
for i,family in enumerate(['FF3','FF5']):
 r=call(parsed[i],'FRENCH_'+family);assert r['source_family']==family and not r['missing_columns']
 results.append(dict(name='legal_'+family,status='PASS',source_line=r['source_line'],source_columns=r['source_columns']))
reject('FF5_into_FF3',lambda:call(parsed[1],'FRENCH_FF3'))
reject('FF3_into_FF5',lambda:call(parsed[0],'FRENCH_FF5'))
for i,family in enumerate(['FF3','FF5']):
 for role in ['FRENCH_MARKET_EXCESS','FRENCH_RF_DAILY']:
  r=call(parsed[i],role);assert r['source_family']==family and r['production_use_approved'] is False
  mask=call(parsed[i],role,use='DATE_VALIDITY_MASK');assert mask['values'] is None and mask['date_valid']
  results.append(dict(name='shared_'+role+'_retains_'+family,status='PASS'))
reject('production_purpose',lambda:call(parsed[0],'FRENCH_FF3',purpose='production'))
reject('strict_PIT_purpose',lambda:call(parsed[0],'FRENCH_FF3',purpose='historical_known_input'))
reject('undeclared_data_use',lambda:call(parsed[0],'FRENCH_FF3',use='REGRESSION_PRODUCTION'))
reject('author_mktrf_alias',lambda:call(parsed[0],'mktrf'))
reject('author_mkt_vw_exc_alias',lambda:call(parsed[0],'mkt_vw_exc'))
wrong=dict(parsed[0],source_family='FF5');reject('forged_family_metadata',lambda:call(wrong,'FRENCH_FF3'))
monthly=dict(parsed[0],frequency='monthly');reject('monthly_into_daily_RF',lambda:call(monthly,'FRENCH_RF_DAILY'))
assert before==[bind(p) for p in paths]
# Check immutable original delivery and READY pins; never edit v1 bytes.
old_manifest=json.loads((OLD/'delivery_manifest.json').read_text());assert all(bind(Path(r['path']))==r for r in old_manifest['files'])
assert bind(OLD/'delivery_manifest.json')==json.loads((OLD/'READY.json').read_text())['manifest']
(H/'test_result.json').write_text(json.dumps(dict(status='PASS_FAMILY_GUARD_DATA_QA_ONLY',tests=results,checks=len(results),public_inputs=before,public_ZIPs_read=2,public_compressed_bytes=sum(r['bytes'] for r in before),v1_bytes_unchanged=True,paid_body_reads=0,factor_values=0,completed_at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat()),ensure_ascii=False,indent=2)+'\n')
print(json.dumps(dict(status='PASS',checks=len(results),old_frozen_unchanged=True),ensure_ascii=False),flush=True)
