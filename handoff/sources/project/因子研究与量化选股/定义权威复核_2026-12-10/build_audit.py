"""Reproducible authority/binding review. Evidence presence is never math acceptance."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
import json,csv,zipfile,hashlib,re,ast
P=Path(__file__).resolve().parent;ROOT=P.parent.parent
B=ROOT/'因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01'
S=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
def load(p):return json.loads(p.read_text())
def sha(b):return hashlib.sha256(b).hexdigest()
catpath=S/'D_REAL统一计算入口_v46/catalog.json';cat=load(catpath)['records']
reg=list(csv.DictReader((ROOT/'因子研究与量化选股/V1.2全量验收/frozen_component_register.csv').open(encoding='utf-8-sig')))
mapping={r['source_id']:r for r in load(S/'A_真实供给接口复用准备_v44/source_mapping533.json')['rows']}
tech={r['id']:r for r in load(B/'technical/talib_catalog_all_v3.json')['records']}
techcheck={r['source_id']:r for r in load(P/'technical_parameter_check.json')}
qlib={r['source_id']:r for r in load(P/'qlib_exact_expression_check.json')['rows']}
jkp={r['catalog_id']:r for f in ['literature/jkp153_root_reviewed_v3.json','literature/extension/jkp_extension251_complete_cards.json']for r in load(B/f)}
osap={r['source_id']:r for r in load(B/'osap/osap_331_source_cards_v1.0.0.json')}
formulaic={r['catalog_id']:r for r in load(B/'literature/formulaic101/formulaic101_complete.json')}
specs=load(S/'D_财报155上下文缺失与合并修复_v31/specs.json')['records']
archives={k:zipfile.ZipFile(P/(k+'_official_pinned.zip'))for k in ['talib','qlib','jkp','osap']}
archive_names={k:{n.split('/',1)[1]:n for n in z.namelist()if '/'in n}for k,z in archives.items()}
def upstream(k,rel):return archives[k].read(archive_names[k][rel])
filechecks=[]
def check(k,rel,p):
 a=upstream(k,rel);b=p.read_bytes();equal=a==b
 filechecks.append({'authority':k,'relative_path':rel,'local_path':str(p),'official_sha256':sha(a),'local_sha256':sha(b),'equal':equal})
 return equal
# The large JKP helper and data preparation source are compared to the newly fetched official tree.
for rel in ['src/jkp/data/aux_functions.py','src/jkp/data/main.py','src/jkp/data/config.py','documentation/documentation.tex']:
 check('jkp',rel,B/'literature/sources/jkp'/rel)
for kind,name in [('loader','loader'),('handler','handler')]:
 check('qlib','qlib/contrib/data/'+name+'.py',B/'composite/sources'/('qlib_'+kind+'.py'))
check('qlib','qlib/data/ops.py',B/'composite/sources/qlib_ops.py')
paper=B/'literature/formulaic101/paper_1601.00991v3.pdf';paper_hash=sha(paper.read_bytes())
rows=[];details={};known={'OSAP:2026.10:'+x for x in ['salecash','DelCOA','currat','pchcurrat']}
jkp_cash={'JKP153:cash_at','JKP153:coa_gr1a','JKP153:aliq_at','JKP-EXT251:cash_cl','JKP-EXT251:cash_lt','JKP-EXT251:cash_gr1a','JKP-EXT251:cash_gr3a','JKP-EXT251:coa_gr3a','JKP-EXT251:oa_gr1a','JKP-EXT251:oa_gr3a','JKP-EXT251:caliq_cl'}
for sid,r in sorted(cat.items()):
 assert sid in mapping and mapping[sid]['parameters']==r['parameters'],sid
 row={'定义ID':sid,'冻结版本':r['effective_project_version'],'冻结参数原文':json.dumps(r['parameters'],ensure_ascii=False,sort_keys=True),'权威公式':'','权威参数结论':'','权威具体入口':'','来源字节核验':'','本地绑定核验':'目录参数与实际注册路由一致','字段与时点裁定':'','最终裁定':'','全量计算建议':'','独立数学与全历史验收':'本轮未重跑；来源核验不等于实现数值通过','组件数':len(r['components'])}
 detail={'catalog_contract_hash':r['contract_hash'],'component_path':r['component_path'],'roles':r.get('field_role_contract'),'route':mapping[sid].get('source_route')}
 if sid.startswith('TALIB::'):
  t=tech[sid];n=sid.split('::')[1].lower();a=check('talib',f'ta_codegen/input/{n}/{n}.c',B/'technical/sources/pinned/ta_codegen/input'/n/(n+'.c'));b=check('talib',f'ta_codegen/input/{n}/{n}.yaml',B/'technical/sources/pinned/ta_codegen/input'/n/(n+'.yaml'));q=techcheck[sid]
  row['权威具体入口']=f'https://github.com/TA-Lib/ta-lib/blob/092329eef3c36a7d7894cede70d8c685e0673516/ta_codegen/input/{n}/{n}.yaml'
  row['权威公式']=t['formula_or_executable_rule'].get('formula_markdown')or'官方逐步算式见同目录'+n+'.c；含种子/递归/边界'
  row['来源字节核验']='官方C/YAML与本地归档逐字节相同'if a and b else'来源冲突'
  row['权威参数结论']='函数参数全部与该官方版本默认值相同；不是仅做范围检查'if not q['issues']and not q['nondefault']else'有差异，见细节'
  row['字段与时点裁定']='OHLCV输入角色、拆股口径、日线采样与递归起点是项目合同；不得把默认周期当收益有效性保证'
  row['最终裁定']='A_函数参数及权威定义已确认'if a and b and not q['issues']and not q['nondefault']else'D_需修正或追查'
  row['全量计算建议']='保留现有官方参数；按原暂停边界等待恢复，正式跑前仍须输入时点检查'
  detail['parameter_check']=q;detail['official_c_url']=row['权威具体入口'].replace('.yaml','.c');detail['implementation_semantics_reproved_this_run']=False
 elif sid.startswith('QLIB::'):
  q=qlib[sid];row['权威公式']=q['official_expression'];row['权威参数结论']='所选'+q['selected_column']+'的公式、窗口/滞后与官方生成器逐字符一致'
  row['权威具体入口']=q['authority_url'];row['来源字节核验']='官方loader/handler/ops与本地归档逐字节核对'
  row['字段与时点裁定']='冻结选择一个官方变体；不是对整个特征族只允许唯一窗口的声明。BETA是价格斜率/收盘价，不是CAPM beta。'
  row['最终裁定']='A_所选权威表达式与参数已确认'if q['exact_expression_equal']else'D_需修正或追查';row['全量计算建议']='保留官方所选列，不擅自把5改成20/30';detail['official_generator_check']=q
 elif sid.startswith('FORMULAIC101:'):
  f=formulaic[sid];p=r['parameters'];expected={'window_parameters':f['window_parameters'],'fractional_windows':f['fractional_windows'],'preserved_numeric_constants':f['mathematical_definition']['source_numeric_constants_preserved']}
  # Cards have richer windows than catalog; compare constants, fractional literals and operator/window tuples separately.
  paper_check=next(x for x in load(P/'formulaic39_原PDF常数独立核对.json')if x['source_id']==sid)
  constant_equal=p.get('preserved_numeric_constants')==expected['preserved_numeric_constants']and paper_check['exact_equal']
  row['权威公式']=f['mathematical_definition']['own_notation'];row['权威具体入口']=f['source']['url'];row['来源字节核验']='原论文归档SHA256与该项原文版本指纹一致'if paper_hash==f['source']['source_pdf_sha256']else'论文版本冲突'
  row['权威参数结论']='原文数字常数逐项一致；操作符范围/ties/缺失/取整并非均有唯一作者口径'if constant_equal else'常数与原文卡不一致'
  row['字段与时点裁定']='原文未完整规定的rank、缺失、样本池和浮点窗口不能伪称作者唯一参数；本地须保留明确项目版本'
  row['最终裁定']='B_原文常数已核_操作符需项目约定'if constant_equal else'D_需修正或追查';row['全量计算建议']='只可按明确项目版本运行；不得当作者精确复现全通过'
  detail.update(original_numeric_constants=expected['preserved_numeric_constants'],constant_equal=constant_equal,open_operator_issues=f['open_operator_issues'],fractional_windows=f['fractional_windows'])
 elif sid.startswith('OSAP:'):
  o=osap[sid];src=o['sources']['implementation'];local=Path(src['local_path']);rel=src['url'].split('/9f053398c4995651d822e90d81526d0644c6f3e5/')[1];equal=check('osap',rel,local)
  row['权威公式']=o['definition']['precise_implementation_formula'];row['权威具体入口']=src['url'];row['来源字节核验']='作者源码与本地归档逐字节一致'if equal else'作者源码字节冲突'
  row['权威参数结论']=o['definition']['window_and_minimum'];row['字段与时点裁定']='本地Sharadar字段/历史池与作者CRSP/Compustat并非自动等价；按实际项目版本区分'
  if sid in known:
   row['最终裁定']='D_CHE字段映射需修正';row['全量计算建议']='使用新广义现金研究版或作者原值；旧结果留存，正式历史不覆盖';row['字段与时点裁定']='CHE不能只绑cashneq；salecash/DelCOA主式受影响；currat/pchcurrat仅act缺失备用分支受影响'
  else:
   row['最终裁定']='C_作者定义有据_本地映射或总体未最终签认';row['全量计算建议']='不按同名宣称作者精确复现；逐项清除映射/样本处理差异后再签认'
  detail['author_window_minimum']=o['definition']['window_and_minimum'];detail['author_missing']=o['definition']['missing_cleaning_and_discrepancy']
 elif sid.startswith(('JKP153:','JKP-EXT251:')):
  j=jkp[sid];row['权威公式']=j['formula']['catalog_version_expression'];refs=j['formula'].get('code_refs',[]);row['权威具体入口']=' | '.join(x['url']for x in refs[:2]);row['来源字节核验']='作者aux_functions/main/config/documentation与本地归档逐字节核对'
  row['权威参数结论']='作者窗口：'+str(j.get('window',''))+'；最少样本：'+str(j.get('minimum_observations',''))
  row['字段与时点裁定']='本地映射：'+json.dumps(specs.get(sid,{}).get('role_bindings',mapping[sid].get('actual_roles')),ensure_ascii=False,separators=(',',':'))
  row['最终裁定']='C_作者定义有据_本地映射或总体未最终签认';row['全量计算建议']='不得把字段相似或component名称当参数确认；作者star变量、年季选择、lag及样本池继续逐项签认'
  if sid in jkp_cash:
   row['最终裁定']='D_CHE字段映射需修正';row['字段与时点裁定']='作者CHE含短期投资，本地现金路径只读cashneq；caliq_cl只影响备用分支，其他项影响主式/派生helper';row['全量计算建议']='新广义现金研究版保留原算子、lag和guard；旧冻结历史不覆盖，不能冒充Compustat逐值等价'
  detail['author_references']=refs;detail['author_window']=j.get('window');detail['author_minimum']=j.get('minimum_observations');detail['author_formula']=j['formula']
 else:raise ValueError(sid)
 if sid in specs:
  sp=specs[sid];detail['native_role_bindings']=sp.get('role_bindings');detail['native_source_parameters']=sp['source_parameters'];detail['native_source_entry']=sp.get('source_entry');detail['native_operator']=sp['operator'];detail['native_model']=sp['model']
 rows.append(row);details[sid]=detail
assert len(rows)==527 and sum(r['组件数']for r in rows)==578 and {r['定义ID']for r in rows}=={r['source_id']for r in reg}
assert all(r['权威具体入口']and r['权威公式']for r in rows)
assert all(r['equal']for r in filechecks),'Official source drift; do not sign off'
with(P/'冻结527_权威定义与参数逐项复核.csv').open('w',encoding='utf-8-sig',newline='')as f:
 w=csv.DictWriter(f,fieldnames=rows[0]);w.writeheader();w.writerows(rows)
(P/'逐项证据与未决口径.json').write_text(json.dumps(details,ensure_ascii=False,indent=2))
(P/'权威来源逐文件字节核对.json').write_text(json.dumps(filechecks,ensure_ascii=False,indent=2))
summary={'definitions':len(rows),'components':sum(r['组件数']for r in rows),'verdict_counts':dict(Counter(r['最终裁定']for r in rows)),'official_file_checks':len(filechecks),'official_file_mismatches':sum(not r['equal']for r in filechecks),'catalog_parameters_match_bound_routes':527,'catalog_sha256':sha(catpath.read_bytes()),'full_historical_run_started':False,'all_527_author_equivalence_accepted':False,'scope':'Definition/parameter provenance and explicit gap audit, NOT a new independent proof of every local implementation'}
(P/'复核统计.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2));print(json.dumps(summary,ensure_ascii=False,indent=2))
