"""Validate documentation structure and bind the new-only delivery,not factor outputs."""
from pathlib import Path
import json,hashlib,ast,datetime,collections
ROOT=Path(__file__).resolve().parent
PARENT=ROOT.parent
PIN='8477adf3071e5e79bcae18d0c11e2cf2fd1f84be'
BASE=f'https://github.com/bkelly-lab/jkp-data/blob/{PIN}/src/jkp/data/aux_functions.py'
def bind(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def main():
 source=(PARENT/'sources/jkp/src/jkp/data/aux_functions.py').read_text();lines=source.splitlines();funcs={n.name:n for n in ast.walk(ast.parse(source)) if isinstance(n,ast.FunctionDef)}
 def ref(fn):
  n=funcs[fn];return dict(function=fn,url=BASE+f'#L{n.lineno}-L{n.end_lineno}',line_start=n.lineno,line_end=n.end_lineno)
 primary=json.loads((PARENT/'jkp153_v2_complete.json').read_text());accounting_me={'at_me','be_me','debt_me','netdebt_me','sale_me','gp_me','ebitda_me','ebit_me','ope_me','ni_me','nix_me','cop_me','ocf_me','fcf_me','div_me','eqbb_me','eqis_me','eqpo_me','eqnpo_me','eqnetis_me','rd_me','cash_me','ival_me'}
 affected=[x['source_code'] for x in primary if x['source_code'] in accounting_me]
 mev=[x['source_code'] for x in primary if x['source_code'] in ['ebitda_mev','bev_mev']]
 corrections=[dict(affected_ids=['JKP153:ni_inc8q'],field='inputs/formula',issue='前153v2直接写季度单季NIq过度具体；固定函数实际使用标准化ni_x与12月滞后，再按3月步长累计8项',corrected_source_input='NI* / code ni_x（作者标准化年度或季度构造路径的income字段），不是自动等ni_qtr',code_formula='ni_inc=1(ni_x_t>ni_x_t−12);sequential no-decrease count at lags0,3,...,21 months capped8;all8 ni_inc nonnull and expanded count>=33',source_refs=[ref('calculate_consecutive_earnings_increases'),ref('create_acc_chars')],publication_status='REPLACE_INCORRECT_SINGLE_QUARTER_INPUT_TEXT;standardized NI* annual/quarter path needs retained version',not_silent_overwrite=True),dict(affected_ids=['JKP153:'+k for k in affected],field='ME input/denominator',issue='前153v2通用ME描述为股票类股市值；会计scale_me实际用me_company',corrected_source_input='公司层面ME_COMPANY；CRSP按PERMCO合并类股，非无条件单类股ME',code_formula='accounting_variable*FX/public_date_ME_COMPANY',source_refs=[ref('scale_me'),ref('add_me_data_and_compute_me_mev_mat_eqdur_vars')],publication_status='USE_COMPANY_LEVEL_DENOMINATOR_FOR_THESE_LISTED_ACCOUNTING_FEATURES_ONLY',do_not_apply_to='div12m_me / chcsho / eqnpo_12m等市场特征各有证券层面函数；不能所有名字含_me都替换'),dict(affected_ids=['JKP153:'+k for k in mev],field='MEV input',issue='市场企业价值需要公司市值及净债务，非单类股市值直接替代',corrected_source_input='MEV=ME_COMPANY+NETDEBT*FX；代码正值保护',source_refs=[ref('scale_mev'),ref('add_me_data_and_compute_me_mev_mat_eqdur_vars')],publication_status='RETAIN_COMPANY_ENTERPRISE_VALUE_VERSION'),dict(affected_ids=['JKP153:noa_at'],field='formula/AT lag',issue='文档表当前AT分母，但固定代码safe_div(noa_x,at_x,noa_at,4)为期初12月AT',corrected_source_input='NOA_t/AT_t−12；期初资产>0且扩展count>12',source_refs=[ref('add_accounting_misc_cols_1'),ref('safe_div')],publication_status='DOC_CODE_CONFLICT;ROOT_SELECT_PINNED_CODE_VARIANT_BEFORE_PUBLISHING_FORMULA')]
 (ROOT/'primary153_source_corrections_addendum.json').write_text(json.dumps(dict(parent_card_version='jkp153_v2_complete.json',old_fixed_files_modified=False,corrections=corrections,acceptance='AUTHOR_SOURCE_TRACE_FOUND;ROOT_REVIEW_REQUIRED',reason='New extension helper tracing uncovered concrete issues in earlier metadata;never claim structure PASS proved formula truth'),ensure_ascii=False,indent=2)+'\n')
 xs=json.loads((ROOT/'jkp_extension251_complete_cards.json').read_text());directory=json.loads((PARENT/'jkp_extension251_pending_directory.json').read_text());assert {x['source_code'] for x in xs}=={x['source_code'] for x in directory};assert len({x['catalog_id'] for x in xs})==251
 assert {x['source_code'] for x in primary}.isdisjoint(x['source_code'] for x in xs)
 for x in xs:
  for key in ['inputs','unit','window','minimum_observations','formula','hypothesis_zh','specialized_tests_proposed_not_run','availability','missing_policy','source_locator']:assert x[key],(x['source_code'],key)
  for i in x['inputs']:assert i['symbol'] and i['name_zh'] and i['unit']
  assert x['formula']['catalog_version_expression']
  assert x['formal_test_executed'] is False
  for f in x['formula']['code_refs']:assert lines[f['line_start']-1].startswith('def '+f['function']+'('),(x['source_code'],f)
 for lo,hi in [(1,50),(51,100),(101,150),(151,200),(201,251)]:assert json.loads((ROOT/f'jkp_extension_batch_{lo:03d}_{hi:03d}.json').read_text())==xs[lo-1:hi]
 parent=json.loads((PARENT/'final_manifest_v1.json').read_text());assert bind(PARENT/'final_manifest_v1.json')['sha256']=='7e2578797e3fd11e1a798294f7a2fa2cf7868874bd43d353da0057a1dddfa8bb'
 for r in parent['artifacts']:
  now=bind(Path(r['path']));assert now['bytes']==r['bytes'] and now['sha256']==r['sha256'],r['path']
 qa=dict(status='PASS_NEW_CARD_STRUCTURE_KEY_COVERAGE_SOURCE_ANCHORS_AND_OLD_BYTE_IMMUTABILITY_ONLY',extension_cards=251,all404=404,original153_kept=153,distinct_card_input_objects=sum(len(x['inputs']) for x in xs),batches_exact=True,all_source_function_lines_match=True,old49_files_unchanged=True,definition_status_counts=dict(collections.Counter(x['definition_status'] for x in xs)),independent_paper_formula_or_research_pass=False,market_data_or_factors_calculated=False)
 (ROOT/'quality_receipt.json').write_text(json.dumps(qa,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps(qa,ensure_ascii=False))
if __name__=='__main__':main()
