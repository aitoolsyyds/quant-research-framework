"""Public pure-selector artificial boundary checks; no default NativeFinancialReader."""
from pathlib import Path
import importlib.util,sys,json,hashlib,copy
from quality_policy import fixture_checks
Q=Path(__file__).resolve().parent;S=Q.parent.parent/'阶段5顺序数据验收/D_财报持仓/repair_v1/financial_interface.py';saved=sys.path[:]
s=importlib.util.spec_from_file_location('A45_accepted_financial_pure',S);k=importlib.util.module_from_spec(s);s.loader.exec_module(k);sys.path[:]=saved
rows=[dict(security_id='ARTIFICIAL:A45',ticker='ARTIFICIAL',dimension='ARY',reportperiod='2019-12-31',field='assets',decision_at='2021-01-04T21:00:00Z',available_at='2020-03-02T21:00:00Z',filing_date='2020-02-28',value='17',status='valid_native_fact')]
new=dict(rows[0],filing_date='2020-10-01',available_at='2020-10-02T20:00:00Z',value=None,status='dependent_nonreliance_scope_review');out=k.select_vintages(rows+[new]);assert len(out)==1 and out[0]['value']is None and out[0]['status']=='dependent_nonreliance_scope_review'
future=dict(new,available_at='2022-01-01T21:00:00Z');out=k.select_vintages(rows+[future]);assert out[0]['value']=='17'
dup=dict(new);out=k.select_vintages(rows+[new,dup]);assert out[0]['value']is None and out[0]['status']=='ambiguous_latest_vintage'
h=[dict(security_id='ARTIFICIAL:A45',currency='USD',dimension='ARQ',reportperiod=d,fiscalperiod=f)for d,f in [('2019-09-30','2019-Q3'),('2019-12-31','2019-Q4'),('2020-03-31','2020-Q1'),('2020-06-30','2020-Q2')]]
assert k.validate_history(h,'ARQ',4)==(True,'');assert not k.validate_history(h[1:],'ARQ',4)[0]
wrong=copy.deepcopy(h);wrong[0]['dimension']='ARY';assert not k.validate_history(wrong,'ARQ',4)[0]
wrong=copy.deepcopy(h);wrong[1]['fiscalperiod']='2019-Q3';assert not k.validate_history(wrong,'ARQ',4)[0]
wrong=copy.deepcopy(h);wrong[1]['fiscalperiod']='2019-Q2';assert not k.validate_history(wrong,'ARQ',4)[0]
r=dict(status='PASS_ARTIFICIAL_PREPROJECTION_BOUNDARIES',checks=fixture_checks()['checks']+8,selector_code=dict(path=str(S),bytes=S.stat().st_size,sha256=hashlib.sha256(S.read_bytes()).hexdigest()),source_real_body_reads=0,NativeFinancialReader_instances=0,factor_runs=0,latest_bad_no_old_fallback=True,strict_fourQ_no_ARY_ART_substitute=True)
(Q/'selector_fixture_checks.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print('PASS',r['checks'],'artificial checks; no REAL read')
