from closeout_common import *

def main():
 cards=json.loads((ROOT/'primary153_static_supplements.json').read_text())
 cons=json.loads((ROOT/'shared_definition_contracts.json').read_text());by={c['id']:c for c in cons}
 patches=[]
 targets={
 'emp_gr1':('EMPLOYEE_GROWTH','minimum_observations/missing_policy','原卡普通差分公式缺实现的ratio!=0保护，员工数不变时固定实现返回NULL，需与文档普通零增长版本并列'),
 'earnings_variability':('EARNINGS_VARIABILITY','minimum_observations','公式期初资产已对，补SAFE_DIV_6、5个年步长有效值、count>60及CROA标准差>0'),
 'sale_emp_gr1':('SALES_EMPLOYEE_GROWTH','inputs/minimum_observations','直接层是sale_emp；sale_x/emp属于底层SAFE_DIV_3依赖，不能把三个列当并列直接原始必需'),
 'ni_ar1':('PERSISTENCE','window/minimum_observations','明确main的5年/至少5配对与12行lag、按同公历月的队列；lagged NI/AT sd>1e-6，不能泛写待核门槛'),
 'ni_ivol':('PERSISTENCE','window/minimum_observations','同ni_ar1回归，残差用sample std；不是RMSE或按n−2算的回归标准误'),
 'eq_dur':('EQUITY_DURATION','window/minimum_observations/inputs','补年度10步AR模型固定系数、期初BE/SALE>1、count>12、FX与公司ME日期层；年/季合并导致会计流量可来自TTM，勿所有路径统称仅年度'),
 'f_score':('PIOTROSKI','minimum_observations/missing_policy','保留九项原式，补资产/流动负债/收入门槛与count>12/24；eqis缺失单项视0而其他缺失传播'),
 'o_score':('OHLSON','minimum_observations','保留原卡正确PI+DP及NIX口径，补各分母保护/两年亏损与12月对称变化要求，不应误改成OCF/LT'),
 'niq_su':('SURPRISE','inputs/minimum_observations','NIq精确为IBQ，即单季度非常项前利润；ni_qtr不是任意总净利润NIQ，也不是年度/TTM ni_x'),
 'saleq_su':('SURPRISE','inputs/minimum_observations','单季度SALEQ；quarterize/YTD回退与最终单季字段分开，mean/sd用shift3的过去变化至少7项且count>36'),
 }
 for code,(cid,fields,reason) in targets.items():
  bound=next(x for x in cards if x['source_code']==code)
  patches.append(dict(catalog_id='JKP153:'+code,fields_to_amend=fields.split('/'),reason=reason,replacement_contract=cid,direct_feature_layer_fields=bound.get('direct_feature_layer_fields'),source_refs=by[cid]['source_refs'],status='PROPOSED_FIXED_IMPLEMENTATION_DEFINITION_ONLY'))
 write('additional_card_patch_proposals.json',patches)
 # Only metadata is checked here. No financial expression or factor data executes.
 checks=[]
 def ck(name,result,detail):checks.append(dict(check=name,pass_=bool(result),detail=detail))
 ck('153_unique_ids',len(cards)==153 and len({c['catalog_id'] for c in cards})==153,{'count':len(cards)})
 ck('contract_id_unique',len(by)==len(cons),{'count':len(cons)})
 ck('all_contract_refs_resolve',all(set(c['contract_refs'])<=set(by) for c in cards),'JSON linkage only')
 ck('accounting_partition',sum(c['binding_class']=='ACCOUNTING_LITERAL_PRIMITIVE_ROUTE' for c in cards)==68 and sum(c['binding_class']=='EXPLICIT_ACCOUNTING_MODEL_OR_EXPRESSION' for c in cards)==26,'68 primitive +26 explicit accounting;59 nonaccounting')
 ck('prc_internal_alias_not_bound',next(x for x in cards if x['source_code']=='prc')['binding_class']=='NONACCOUNTING_SAFE_DIV_NOT_APPLICABLE','bidask_hl internal alias excluded from top-level characteristic route')
 refs=[r for c in cons for r in c['source_refs']]
 ck('function_lines_match_pinned_AST',all(r['function'] in FUNCS and r['line_start']==FUNCS[r['function']].lineno and r['line_end']==FUNCS[r['function']].end_lineno and r['source_file_sha256']==bind(SRC/AUX)['sha256'] for r in refs),{'source_refs_checked':len(refs)})
 old=json.loads((ROOT/'source_bindings.json').read_text())
 bindings=old['source_files']+old['readonly_cards'];ck('read_only_source_bytes_unchanged',all(bind(Path(b['path']))==b for b in bindings),{'bindings':len(bindings)})
 ps=json.loads((ROOT/'priority_card_patch_proposals.json').read_text())
 def balanced(t):
  stack=[];pairs={')':'(',']':'[','}':'{'}
  for ch in t:
   if ch in '([{':stack.append(ch)
   elif ch in ')]}':
    if not stack or stack.pop()!=pairs[ch]:return False
  return not stack
 ck('QMJ_notation_delimiters_balanced',all(balanced(p['replacement']['formula']) for p in ps if p['catalog_id'].split(':')[-1].startswith('qmj')),'Notation audit only, not formula execution or economic acceptance')
 ck('z_score_no_extra_current_ME',set(next(x for x in cards if x['source_code']=='z_score')['direct_feature_layer_fields'])=={'ca_x','cl_x','at_x','re','ebitda_x','me_fiscal','lt','sale_x'},'actual direct col reads')
 ck('ocf_quarter_direct_not_annual',next(x for x in cards if x['source_code']=='ocfq_saleq_std')['direct_feature_layer_fields']==['ocf_qtr','sale_qtr'],'source flow fallback separate')
 write('static_metadata_verification.json',dict(checks=checks,all_metadata_checks_pass=all(c['pass_'] for c in checks),scope='JSON counts/linkage, source byte identity/AST function boundaries and math notation delimiters only;NO factor numeric, research validity or original paper equivalence test',factor_values_computed=0,market_data_rows_read=0))
 if not all(c['pass_'] for c in checks):raise ValueError(checks)
 # Human reference, one mode: facts and boundaries.
 (ROOT/'原153共同定义收尾说明.md').write_text('''# 原153共同定义收尾\n\n本批为固定作者实现的静态资料补充。版本为 `8477adf3071e5e79bcae18d0c11e2cf2fd1f84be`。旧 root v3、153/251原卡及其冻结清单均保持原字节。没有读取市场数据，也没有计算因子值或执行有效性检验。\n\n`primary153_static_supplements.json` 为153项适用绑定。其中94项属于作者会计输出：68项直接绑定除法、缩放或增长算子，26项绑定专门模型及表达式。其余59项不适用会计 safe_div，其中QMJ四项另有精确分层补充，其余市场特征沿用旧卡边界。本批不能解除这些市场特征原有的未核事项。\n\n`shared_definition_contracts.json` 含48个共同合同，`ordered_field_expression_paths.json` 保留105条有序字段表达式。直接输入是最终特征计算读取的字段；helper中的 coalesce 为有序备选，不要求全部原始备选同时存在。`static_primitive_routes.json` 包括292条源码路由，存在内部同名输出，不能不加作用域过滤就当最终153绑定。目录 prc 已排除 bidask_hl 内部的同名调整表达式。\n\n六项优先补丁在 `priority_card_patch_proposals.json`。另十项精确补充在 `additional_card_patch_proposals.json`。这些文件为root合并建议，未改旧卡。所有 ni_x 中文应称口径整理后的非常项前利润，避免把字段整理与统计zscore混淆。\n\nQMJ先对16个底层字段按国家月份定向zrank，子层忽略缺失项求均值，round10后再次zrank。顶层对三项已标准化子分数作严格加法除3，任何一项缺失则缺失，再round10和zrank。每次zrank至少10个有效股票，平均秩处理并列，分母为秩的样本标准差。QMJ最终单位是无量纲秩标准分。增长子项为60个月比率差，不是增长率；季度盈利波动先乘2，缺失时才取年度波动。\n\n固定 main.py 104–106确实传 convert_to_usd=1，aux中按报告期末FX转换指定会计金额并将币种置USD。市场构造路径按百万USD形成ME。load_mkt_equity_data仅把me_company改名为me_fiscal并按键取max，本身不转币。独立convert_to_usd=0调用不能继承同币种前提；真实FX值和覆盖未在本资料任务核验。\n\n季度 ni_qtr 是IBQ，而ni_x可来自年度或季度TTM路径；ocf_qtr和sale_qtr不是年度OCF/SALE的并列必需。年季最终合并按每项非空及较新datadate选择，相同datadate年度优先。count是完整月格跨度，不能解释成有效财报数。模型public_date为期末加4月，最长延用18月，不是历史公告接收时间或首次数据库推送证据。\n\n新增具体差异包括emp_gr1的零变化返回NULL、earnings_variability内部SAFE_DIV_6使用期初资产、季度波动16/20季及最低数、ni_ar1/ni_ivol的5年同公历月配对窗口。已有文档与代码冲突仍保留不同版本，不将源码版本升级为原论文定义或研究有效性通过。\n\n静态核验只检查153唯一键、共同合同引用、来源hash与AST函数行号、六项补丁数学括号及直接字段边界。准确结果见 static_metadata_verification.json。后续数值边界、历史可用性和逐篇原论文对照仍未执行。\n\n可复现入口依次为 extract_static_routes.py、build_priority_patches.py、build_shared_contracts.py、build_bindings.py、finalize_closeout.py。这些脚本仅解析本地源码、字面元数据和JSON，不导入JKP或运行其财务表达式。\n''')
 print(json.dumps({'metadata_checks':len(checks),'passed':len(checks),'additional_patches':len(patches)},ensure_ascii=False))
if __name__=='__main__':main()
