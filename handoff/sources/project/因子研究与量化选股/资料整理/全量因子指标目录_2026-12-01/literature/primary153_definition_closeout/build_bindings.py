from closeout_common import *

def main():
 routes=json.loads((ROOT/'static_primitive_routes.json').read_text())
 contracts=json.loads((ROOT/'shared_definition_contracts.json').read_text())
 # Restrict output-name matching to the actual accounting output namespace.
 acc=ast.literal_eval(FUNCS['acc_chars_list'].body[0].value)
 fields=json.loads((ROOT/'ordered_field_expression_paths.json').read_text())
 special={
 'niq_su':('SURPRISE',['ni_qtr'],['standardized_unexpected','create_acc_chars']),
 'saleq_su':('SURPRISE',['sale_qtr'],['standardized_unexpected','create_acc_chars']),
 'ni_inc8q':('NI_CONSECUTIVE',['ni_x'],['calculate_consecutive_earnings_increases']),
 'eq_dur':('EQUITY_DURATION',['ni_x','be_x','sale_x','fx','me_company'],['equity_duration_cd','add_me_data_and_compute_me_mev_mat_eqdur_vars']),
 'capex_abn':('CAPEX_ABNORMAL',['capx','sale_x'],['compute_capex_abn']),
 'niq_be_chg1':('QUARTERLY_PROFIT_CHANGE',['niq_be'],['create_acc_chars']),
 'niq_at_chg1':('QUARTERLY_PROFIT_CHANGE',['niq_at'],['create_acc_chars']),
 'at_turnover':('OPERATING_AVERAGES',['sale_x','at_x'],['add_liq_and_efficiency_ratios','temp_rat_other','mean_year']),
 'f_score':('PIOTROSKI',['ni_x','ocf_x','at_x','dltt','ca_x','cl_x','gp_x','sale_x','eqis_x'],['pitroski_f']),
 'o_score':('OHLSON',['at_x','ca_x','lt','cl_x','debt_x','nix_x','pi_x','dp'],['ohlson_o']),
 'z_score':('ALTMAN_Z',['ca_x','cl_x','at_x','re','ebitda_x','me_fiscal','lt','sale_x'],['altman_z']),
 'saleq_gr1':('QUARTERLY_SALES_GROWTH',['sale_qtr'],['create_acc_chars']),
 'emp_gr1':('EMPLOYEE_GROWTH',['emp'],['emp_gr']),
 'rd5_at':('RD_CAPITAL',['xrd','at_x'],['create_acc_chars']),
 'dsale_dinv':('CHANGE_TO_EXPECTED',['sale_x','invt'],['chg_to_exp','create_acc_chars']),
 'dsale_drec':('CHANGE_TO_EXPECTED',['sale_x','rect'],['chg_to_exp','create_acc_chars']),
 'dgp_dsale':('CHANGE_TO_EXPECTED',['gp_x','sale_x'],['chg_to_exp','create_acc_chars']),
 'dsale_dsga':('CHANGE_TO_EXPECTED',['sale_x','xsga'],['chg_to_exp','create_acc_chars']),
 'sale_emp_gr1':('SALES_EMPLOYEE_GROWTH',['sale_emp'],['create_acc_chars','financial_soundness_and_misc_ratios_exps']),
 'tangibility':('TANGIBILITY',['che','rect','invt','ppegt','at_x'],['tangibility']),
 'kz_index':('KZ',['ni_x','dp','ppent','at_x','me_fiscal','be_x','debt_x','seq_x','div_x','che'],['kz_index']),
 'ocfq_saleq_std':('VOLATILITY_HELPERS',['ocf_qtr','sale_qtr'],['volq','create_acc_chars']),
 'ni_ar1':('PERSISTENCE',['ni_x','at_x'],['compute_earnings_persistence']),
 'ni_ivol':('PERSISTENCE',['ni_x','at_x'],['compute_earnings_persistence']),
 'aliq_mat':('LIQUIDITY_MARKET_ASSETS',['aliq_x','fx','mat'],['add_me_data_and_compute_me_mev_mat_eqdur_vars']),
 'ocf_at_chg1':('OCF_ASSET_CHANGE',['ocf_at'],['create_acc_chars']),
 }
 def add(id,formula,rules,fns):
  contracts.append(dict(id=id,formula=formula,rules=rules,source_refs=[ref(f) for f in fns],remaining_unknown=['固定实现静态定义；不是历史可用时点或数值正确性验收']))
 add('QUARTERLY_PROFIT_CHANGE','niq_be_chg1=niq_be_t−niq_be_t−12；niq_at_chg1同理，count>12',['底层niq_be/niq_at按SAFE_DIV_9，分子单季NIq=IBQ，分母滞后3月；不是累计TTM ROE变化'],['create_acc_chars'])
 add('QUARTERLY_SALES_GROWTH','sale_qtr_t/sale_qtr_t−12−1 if count>12 and lag12(sale_qtr)>0',['sale_qtr直接SALEQ；年度面板此列NULL，不与年度SALE*/REVT同时作为直接输入'],['create_acc_chars'])
 add('SALES_EMPLOYEE_GROWTH','(SALE*_t/EMP_t)/(SALE*_t−12/EMP_t−12)−1',['sale_emp底层SAFE_DIV_3(SALE*,EMP)，各期EMP>0；外层count>12且lag12(sale_emp)>0；季度EMP强制NULL','直接特征层输入sale_emp，其底层sale_x/emp是依赖，不混成额外并列直接输入'],['create_acc_chars','financial_soundness_and_misc_ratios_exps'])
 add('LIQUIDITY_MARKET_ASSETS','ALIQ*_t*fx_t/MAT_t−12',['只要求同gvkey相距12行及MAT_lag!=0；MAT已由ME+AT*FX−BE*FX构造且上游强制正','不误写为当期MAT分母；代码本条没有另外count>12的门槛'],['add_me_data_and_compute_me_mev_mat_eqdur_vars'])
 add('OCF_ASSET_CHANGE','ocf_at_t−ocf_at_t−12 if count>12',['底层ocf_at=OCF*/AT*要求AT*>0；不是分子OCF的同比增长率'],['create_acc_chars'])
 add('EARNINGS_VARIABILITY','sd5annual(NI*_t/AT*_t−12)/sd5annual(OCF*_t/AT*_t−12)',['内部两比率SAFE_DIV_6，期初资产!=0而非>0；外层SAFE_DIV_1再叠加sd_CROA>0、两序列各至少5、count>60','按0,12,24,36,48月取样；样本sd，不年化；docstring概述NI/AT省略滞后，实际代码分支优先保留'],['earnings_variability'])
 add('QMJ_GROWTH_COMPONENTS','gpoa_ch5=Δ60(GP*/AT*);roe_ch5=Δ60(NI*/BE*);roa_ch5=Δ60(NI*/AT*);cfoa_ch5=Δ60(OCF*/AT*);gmar_ch5=Δ60(GP*/SALE*)',['每个端点比率分母<=0置NULL；count<=60置NULL，否则差分，不是增长率或五年CAGR','NI*为口径整理后的非常项前利润，不是统计标准化分数；这些底层变化再按QMJ_LAYERS定向zrank'],['chg_var1_to_var2','add_accounting_misc_cols_2'])
 # Currency conditions are explicit and conditional on the owning entry point.
 add('CURRENCY_MAIN_CALL','main.py:104–106传standardized_accounting_data(paths,"world",1,...,1,...)，第三参数convert_to_usd=1',['aux:4448–4453的flag分支确实将avars/qvars按datadate FX转换，并把curcd/curcdq置USD；不是仅因变量名推断','load_mkt_equity_data本身不做FX或单位转换，只把市场面板me_company别名为me_fiscal并按gvkey/eom max','固定市场建表中CRSP me=price*(shrout/1000)，Compustat me=prc_local*fx*cshoc（股数以百万），故该主流程意图为USD百万；具体源值/FX覆盖未读取市场数据核验','convert_to_usd=0的独立调用不能继承同币种断言：z_score/KZ直接使用me_fiscal，需要另行保证会计金额与市场ME币种/金额尺度相同；本补充不认证该分支','ni_x中文统一称口径整理后的非常项前利润；不是统计zscore，不泛称所有原始NI同一归属'],['standardized_accounting_data','add_fx_and_convert_vars','load_mkt_equity_data'])
 # Add precise main/market snippets as source locations, not unverified paper claims.
 currency=contracts[-1]
 currency['additional_source_locations']=[dict(path=str(SRC/'src/jkp/data/main.py'),line_start=104,line_end=106,sha256=bind(SRC/'src/jkp/data/main.py')['sha256']),dict(path=str(SRC/AUX),line_start=582,line_end=582,sha256=bind(SRC/AUX)['sha256']),dict(path=str(SRC/AUX),line_start=1930,line_end=1956,sha256=bind(SRC/AUX)['sha256'])]
 bycode={}
 for r in routes:
  if r['source_code'] in acc:bycode.setdefault(r['source_code'],[]).append(r)
 prim_contract={'var_growth':'GROWTH','chg_to_assets':'ASSET_CHANGE','chg_to_lagassets':'LAGGED_ASSET_CHANGE','chg_to_avgassets':'LONG_NOA_CHANGE','scale_me':'FX_AND_MARKET_SCALE','scale_mev':'FX_AND_MARKET_SCALE'}
 out=[]
 priority={x['catalog_id'].split(':')[1]:x for x in json.loads((ROOT/'priority_card_patch_proposals.json').read_text())}
 for card in CARDS:
  code=card['source_code'];isacc=code in acc
  item=dict(catalog_id=card['catalog_id'],source_code=code,source_version=PIN,supplement_type='STATIC_DEFINITION_BINDING_NOT_NUMERICAL_OR_RESEARCH_PASS',original_paper_status='仅固定作者实现；原论文全文逐篇未核',root_v3_readonly_sha256=bind(LIT/'jkp153_root_reviewed_v3.json')['sha256'])
  cs=[];fs=[];refs=[]
  if isacc:
   cs=['RAW_HELPER_PATHS','RAW_GRID_AND_SOURCE','ANNUAL_QUARTER_MERGE','PUBLIC_DATE_MODEL','CURRENCY_MAIN_CALL']
   if code in special:
    con,fs,fns=special[code];cs.append(con);refs=[ref(f) for f in fns];kind='EXPLICIT_ACCOUNTING_MODEL_OR_EXPRESSION'
   else:
    rs=bycode.get(code,[])
    if not rs:raise ValueError(('missing accounting route',code))
    item['primitive_routes']=rs;fs=list(dict.fromkeys(f for r in rs for f in r['direct_fields']));refs=[r['source_ref'] for r in rs];kind='ACCOUNTING_LITERAL_PRIMITIVE_ROUTE'
    for r in rs:cs.append('SAFE_DIV_'+str(r['mode']) if r['primitive']=='safe_div' else prim_contract[r['primitive']])
    if code=='earnings_variability':cs.append('EARNINGS_VARIABILITY')
    if code=='ival_me':cs.append('INTRINSIC_VALUE')
   if any(x in fs for x in ['ni_qtr','sale_qtr','ocf_qtr']) or code.startswith('niq_'):cs+=['QTR_FLOW','TTM_CONTINUITY']
   if 'me_fiscal' in fs or 'me_company' in fs or 'mat' in fs or 'mev' in fs:cs+=['FISCAL_VS_PUBLIC_ME','FX_AND_MARKET_SCALE']
   item['direct_feature_layer_fields']=fs
   item['upstream_field_paths']=[dict(field=f,expression_indices=[i for i,x in enumerate(fields) if x['output_field']==f],ordered_alternatives_not_joint_requirements=True) for f in fs]
   item['dependency_rule']='直接字段在本特征计算层读取；*_x及季度字段的原始回退见ordered_field_expression_paths及共享合同。coalesce备选不是全部并列必需，季度/年度源按模型合并。'
   item['still_unknown']=['实际历史公告/接收/修订可用时点，4月/18月是作者建模时序','原数据币种/单位/缺失覆盖和函数数值行为；本轮未读市场数据或运行财务表达式','原论文原始定义与固定作者变体完全等同，除已列文档差异外也不作普遍保证']
  else:
   kind='NONACCOUNTING_SAFE_DIV_NOT_APPLICABLE'
   cs=['NOT_ACCOUNTING_SAFE_DIV'];refs=card.get('formula',{}).get('code_refs',[])
   item['safe_div_status']='本项非会计safe_div输出；无需以会计除法待核阻断已有市场定义资料'
   item['existing_definition_reference']=dict(path=str(LIT/'jkp153_root_reviewed_v3.json'),catalog_id=card['catalog_id'])
   item['still_unknown']=['本窄任务不重新审计日度回归/市场/季节性实现；沿用rootv3的逐项已知限制与未核项','任何未来数值实现、原始论文等同与有效性均未在此验收']
   if code.startswith('qmj'):
    cs+=['QMJ_LAYERS','Z_RANK','QMJ_GROWTH_COMPONENTS','VOLATILITY_HELPERS','CURRENCY_MAIN_CALL'];item['priority_patch_reference']='priority_card_patch_proposals.json#'+card['catalog_id'];item['direct_feature_layer_fields']=[x['code_field'] for x in priority[code]['replacement']['direct_inputs']];refs=[ref('quality_minus_junk'),ref('z_ranks')]
  item['binding_class']=kind;item['contract_refs']=list(dict.fromkeys(cs));item['source_refs']=refs
  out.append(item)
 write('shared_definition_contracts.json',contracts)
 write('primary153_static_supplements.json',out)
 write('resolved_vs_remaining.json',dict(total_cards=len(out),accounting_cards=sum(x['source_code'] in acc for x in CARDS),accounting_primitive_cards=sum(x['binding_class']=='ACCOUNTING_LITERAL_PRIMITIVE_ROUTE' for x in out),accounting_explicit_cards=len(special),nonaccounting_cards=sum(x['source_code'] not in acc for x in CARDS),shared_contracts=len(contracts),ordered_field_expressions=len(fields),discarded_name_collision=dict(code='prc',reason='bidask_hl内部把prc改为prc/adjfct，不是目录prc最终生成，禁止仅输出同名就误绑定',line=8056),resolved=['九种safe_div条件/滞后/分组区别','94项会计输出的直接层输入/原始回退路径索引及特殊模型合同','年/季来源合并、单季IBQ、YTD季度化/TTM、月格count与非空有效季度的区别','主流程convert_to_usd=1与me_fiscal不自行转币、可选flag=0不继承币种一致前提','QMJ各级秩标准化/缺失均值/顶层严格三项与直接输入单位','员工零变化返回NULL，收益变异性分母期初资产、季度波动真实跨度等静态细节'],remaining=['原始论文全文逐项比对','实际历史公开时间/修订与作者4月滞后模型差异','市场原始币种/FX值、零缺失数据/证券身份','mode9未显式.over等依赖排序和运行时的数值行为','文档和固定实现真实冲突保留双版本，不能统一成PASS','59项非会计输出中除QMJ外的已有市场实现不在本窄任务重审'],no_factor_values_or_research_tests_run=True))
 print(json.dumps(dict(cards=len(out),accounting=len([x for x in out if x['source_code'] in acc]),contracts=len(contracts)),ensure_ascii=False))
if __name__=='__main__':main()
