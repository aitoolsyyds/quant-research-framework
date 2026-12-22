"""Bounded actual saved annual report check and direct author's value read; no production writes."""
from pathlib import Path
from fractions import Fraction
from datetime import datetime
import json,hashlib,csv
from calculator import calculate,published_value,VERSION
P=Path(__file__).resolve().parent;ROOT=P.parents[1];S=ROOT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';inputs=S/'A_REAL财报162共享输入_v45/run_shared_v3/input_contexts.json';blob=inputs.read_bytes();all_contexts=json.loads(blob)
context=next(x for x in all_contexts if x['security_id']=='SHARADAR:199059'and x['dimension']=='ARY');fields=['revenue','cashneq','investmentsc'];facts=[r for r in context['facts']if r['reportperiod']=='2019-09-28'and r['field']in fields];assert len(facts)==3
for r in facts:
 assert r['source_quality_state']=='VALID'and r['status']=='valid_native_fact'
 assert r['currency']=='USD'and r['unit']=='currency'
 assert datetime.fromisoformat(r['assumed_available_at'])<datetime.fromisoformat('2021-01-04T21:00:00+00:00')
assert len({(r['security_id'],r['dimension'],r['reportperiod'],r['filing_date'],r['parquet_physical_ordinal'])for r in facts})==1
class SelectedContext:
 def value(self,field):return Fraction(next(r['value']for r in facts if r['field']==field))
corrected=calculate(SelectedContext());old=SelectedContext().value('revenue')/SelectedContext().value('cashneq')
backup=ROOT/'数据备份/OSAP_2026.10';panel=backup/'公开数据/Firm Level Characteristics/Placebos.parquet';external=published_value(panel,14593,202012);gap=abs(float(corrected)-external['raw'])
# One-point identity evidence is explicit; no inferred full-history bridge.
pool_ref=S/'A_完整总体与市场余项_v9/decision_202012_20210104_eligible.parquet';import pyarrow.parquet as pq
native=[r for r in pq.ParquetFile(pool_ref).read(columns=['permaticker','ticker_canonical']).to_pylist()if r['permaticker']==199059];assert native==[{'permaticker':199059,'ticker_canonical':'AAPL'}]
prior=json.loads((ROOT/'核查/OSAP_High52_2026-11-30/manifest.json').read_text());assert prior['sample']['AAPL']==14593
result={'factor':'OSAP:2026.10:salecash','new_local_version':VERSION,'native_security':'SHARADAR:199059','published_permno':14593,'identity_scope':'AAPL202012 existing bounded evidence only','reportperiod':'2019-09-28','month':202012,'facts':[{k:r[k]for k in ['field','value','currency','unit','filing_date','parquet_physical_ordinal','assumed_available_at']}for r in facts],'old_cash_only_value':float(old),'corrected_broad_cash_value':float(corrected),'corrected_exact':str(corrected),'published_value':external['raw'],'absolute_difference_after_fix':gap,'relative_difference_after_fix':gap/abs(external['raw']),'old_difference':abs(float(old)-external['raw']),'reuse_as_official_author_series':'YES, on explicit PERMNO/month and release-snapshot research semantics','overwrite_corrected_local_series_as_equal':'NO: actual residual differs; full identity/availability equivalence unverified','production_rows_overwritten':0,'full_history_recalculation_started':False,'source_input_sha256':hashlib.sha256(blob).hexdigest(),'calculator_sha256':hashlib.sha256((P/'calculator.py').read_bytes()).hexdigest()}
(P/'真实数据修正及公开复用验证.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps({k:v for k,v in result.items()if k not in ['facts']},ensure_ascii=False,indent=2))
