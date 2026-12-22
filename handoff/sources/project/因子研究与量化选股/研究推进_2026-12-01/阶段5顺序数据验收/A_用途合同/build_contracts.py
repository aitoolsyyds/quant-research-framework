from pathlib import Path
import json,csv,hashlib,datetime,re,collections
R=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股'); O=Path(__file__).resolve().parent; A=R/'研究推进_2026-12-01/A_指标数据映射'; C=R/'资料整理/全量因子指标目录_2026-12-01'; M=R/'中控/新中控接手_2026-12-01'
def load(p):return json.loads(p.read_text())
def save(n,x):(O/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
inputs=[A/'support_matrix.json',A/'queue_v1/execution_queue.json',M/'阶段5_数据用途就绪清单_v2.json',M/'stage5_data_audit_v2/数据用途依赖盘点.json',C/'literature/primary153_definition_closeout/ordered_field_expression_paths.json']
m=load(inputs[0]);q=load(inputs[1]);inv=load(inputs[3]); graph=load(inputs[4]); byfield=collections.defaultdict(list)
for n in graph:byfield[n['output_field']].append(n)
cardfiles=['osap/osap_331_source_cards_v1.0.0.json','literature/jkp153_root_reviewed_v3.json','literature/extension/jkp_extension251_complete_cards.json','technical/talib_catalog_all_v3.json','composite/qlib_feature_families.json','literature/formulaic101/formulaic101_complete.json','literature/portfolio_definitions_root_v3.json','literature/globalq_followup/author_unique_definition_cards.json']
cards={}
for f in cardfiles:
 p=C/f;inputs.append(p);v=load(p);v=v if isinstance(v,list) else v.get('records',[])
 for z in v:
  sid=z.get('source_id',z.get('catalog_id',z.get('id')))
  if sid:cards[sid]=(str(p),z)
schema=R/'研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv';inputs.append(schema)
fields={f"{z['table']}.{z['field']}":z for z in csv.DictReader(schema.open(encoding='utf-8-sig'))}
active={'可支持','需适配'}; gaps=[]; contracts=[]; demands=collections.defaultdict(set)
def gap(sid,code,detail,evidence,owner,scope='feature_input',status='PARTIAL'):
 g={'gap_id':sid+'::'+code,'source_id':sid,'code':code,'status':status,'detail':detail,'evidence':evidence,'owner_interface':owner,'affected_use':scope,'closure':'提供实际字段/单位/时点及清洗前后计数、例外逐项定位，由中控独立签收；本合同不代替数值验证'};gaps.append(g);return g['gap_id']
for x in m:
 sid=x['source_id']; fs=x['actual_table_fields']; tables={f.split('.')[0] for f in fs}; cand=x['data_support_status'] in active; cardpath,card=cards.get(sid,('',{})); ids=[]
 roots=x.get('jkp_static_dependency_supplement',{}).get('direct_feature_layer_fields',[]); nodes=[]; seen=set()
 def walk(f):
  if f in seen:return
  seen.add(f)
  for n in byfield.get(f,[]):
   nodes.append(n)
   for ref in n['field_references']:
    if ref!=f:walk(ref)
 for f in roots:walk(f)
 axes={'identity':{'required':'历史Nasdaq普通股真实类股键、有效日期；permaticker非PERMNO，发行人财报对类股的明确映射','owner':'B','status':'WAIT_CURRENT_STAGE5_EVIDENCE'},'clock':{'required':'observation/publication/available_after/revision分列；所有依赖available_after<=用途决策时钟，不以后来修订回填','owner':'B/D','status':'WAIT_CURRENT_STAGE5_EVIDENCE'},'window':{'source_exact':x.get('window_unit_notes'),'card_window':card.get('window',card.get('window_and_minimum',card.get('history_rule',card.get('minimum_history',card.get('lookback'))))),'required':'按固定公式区分交易会话/日历月/季度/年；不依名称后缀推定252交易日，不填缺月；最小历史/有效数按源','status':'CONTRACT_ONLY'}}
 if 'stocks' in tables:
  axes['price_volume']={'fields':[f for f in fs if f.startswith('stocks.')],'required':'OHLCV同类股同快照同拆股基准；closeadj含分配不重复加现金或乘拆股；volume与price单位匹配；非正价格/零量/停牌/缺会话分别计数。closeadj收益不自动保证未知退出权利。','owner':'B','status':'WAIT_CURRENT_STAGE5_EVIDENCE'}
 if 'fundamentals' in tables:
  axes['accounting']={'fields':[f for f in fs if f.startswith('fundamentals.')],'required':'明确ARQ/ARY/ART或MRQ/MRY/MRT、原始公布/修订；存量时点、流量季度/年度/TTM不混；同比与月展开滞后不等于季度行数。金额币种与单位及EPS/basic-diluted/每股拆股口径逐字段对齐；发行人金额不可当每类股独立公司金额。','owner':'D','status':'WAIT_CURRENT_STAGE5_EVIDENCE'}
 if 'daily' in tables:
  axes['valuation']={'required':'daily是估值比率非OHLCV；marketcap单位USD million与fundamentals美元显式换算；company与class市值、price与EPS币种同基准，历史日期对齐而非最新值回填','owner':'B/D','status':'WAIT_CURRENT_STAGE5_EVIDENCE'}
 if 'actions' in tables:
  axes['actions_feature']={'required':'本行实际公式若使用历史行动则按原定义取得已生效行动及单位/同日多事件顺序，C证据只支持已核用途；与条件未来label的退出处理分开','owner':'C','status':'WAIT_CURRENT_STAGE5_EVIDENCE'}
 if 'holdings' in tables:
  axes['holdings']={'required':'报告期date不等于披露日，需filing/received/revision可用时点；不得机械+45日宣称已实证。回顾性快照只能单列用途，不能替代原历史可知逐股目标。','owner':'D','status':'WAIT_SCOPE'}
  ids.append(gap(sid,'HOLDINGS_PIT','本地holdings及ticker/investor元表无披露/修订生效字段；历史可知用途等待D证据；不启动83m行重扫。',str(R/'研究推进_2026-12-01/阶段5顺序数据验收/D_财报持仓/field_demand.json'),'D',status='WAIT_SCOPE'))
 # Preserve complete static source definitions, source constraints and ordered formula closure; no inferred equivalence.
 supplemental=[]
 nodefields={n['output_field'] for n in nodes}
 if 'cop_x' in nodefields:
  supplemental += [{'input':'ebitda_x/oacc_x/xrd','candidate_fields':['fundamentals.ebitda','fundamentals.rnd'],'requirement':'COP作者为ebitda_x+coalesce(xrd,0)-oacc_x；旧gp/sgna/应收库存应付映射不足。oacc_x全递归分支单列；仅xrd源允许缺失零。','evidence':[n for n in nodes if n['output_field']=='cop_x']}]
 if any(n['output_field']=='aliq_x' for n in nodes):
  supplemental += [{'input':'coa_x','candidate_fields':['fundamentals.assetsc','fundamentals.cashneq'],'requirement':'ALIQ需要coa_x的源定义，不能仅cash/assets/assetsc/intangibles四字段就算齐备；见递归路径和各回退分支。','evidence':[n for n in nodes if n['output_field'] in ['aliq_x','coa_x']]}]
 if ('rvol' in json.dumps(x.get('definition'),ensure_ascii=False).lower() or any('rvol' in str(a).lower() for a in x['required_fields'])) and x['source_group'].startswith('JKP'):
  supplemental += [{'input':'ret_exc / risk-free','candidate_fields':[],'requirement':'作者rvol使用ret_exc，raw ret仅用于近常数保护；需日无风险率/币种/日化及日期对齐，或另立raw-ret研究版本不得称原样。','evidence':str(C/'literature/sources/jkp/src/jkp/data/aux_functions.py')+':9403-9418'}]
 if 'TALIB' in sid:
  axes['technical_input']={'required':'inReal必须声明调用序列及单位；读实际C实现/参数，不自动等于close收益。输入high/low/volume同步；lookback、unstable period、递推初始化、确认延迟保留。未发行函数/未来确认不可当即执行。','input_doc':card.get('inputs'),'parameters':card.get('parameter_schema_yaml'),'owner':'B','status':'CONTRACT_ONLY'}
 if 'FORMULA' in sid.upper():
  axes['operators']={'required':'真实VWAP/行业分组/市值必须各自证据；不能用HLC3或当前行业静默替代。min/max重载及未披露算子保留原定义约束。','constraints':x.get('definition_constraints'),'status':'WAIT_DEFINITION_IF_AMBIGUOUS'}
 for z in supplemental:
  ids.append(gap(sid,'SUPPLEMENT_'+str(len(ids)),z['requirement'],z['evidence'],'D' if 'fundamentals' in tables else 'B',status='WAIT_SCOPE' if not z['candidate_fields'] else 'PARTIAL'))
 for f in fs:
  demands['D' if f.startswith(('fundamentals.','holdings.','holdings_ticker.')) else 'B'].add(f)
 for z in supplemental:
  for f in z['candidate_fields']:demands['D'].add(f)
 state='PARTIAL' if cand else ('REFERENCE_ONLY' if x['data_support_status']=='非待测指标' else 'WAIT_SCOPE')
 if cand and any(g['status']=='WAIT_SCOPE' for g in gaps if g['source_id']==sid):state='WAIT_SCOPE'
 contracts.append({'source_id':sid,'concept_family':x['concept_family'],'source_version':x['source_version'],'cohort':'candidate_795' if cand else 'held_reference_358','frozen_support_status':x['data_support_status'],'data_use_status':state,'controller_stage5_acceptance':None,'definition':x['definition'],'original_required_symbols':x['required_fields'],'original_input_bindings':x['input_bindings'],'original_actual_fields':fs,'field_semantics':[{'field':f,**fields[f]} for f in fs if f in fields],'formula_source_card':cardpath,'semantic_review_scope':'SOURCE_CARD_REQUIREMENTS_BOUND; DEEP_PUBLIC_REVIEW_SUBSET_ONLY; NOT_EXHAUSTIVE_FORMULA_IMPLEMENTATION_ACCEPTANCE','source_window_inputs':{k:v for k,v in card.items() if k in ['inputs','required_inputs','window','minimum_observations','availability','missing_policy','input_fields','history_rule','window_and_minimum','units','frequency','lookback','minimum_history','window_parameters','open_operator_issues']},'axes':axes,'ordered_upstream_paths':nodes,'upstream_rule':'原binding_level仅索引标签，不代表每个引用可替代。算术项同时必需；仅显式coalesce(...,0)可选零；coalesce非零支路有序回退；同名字段多次赋值按源顺序执行，后置filter不可当替代。保留表达式，未展开控制变量列为待核子合同','supplemental_requirements':supplemental,'specific_limits':x['specific_limits'],'gap_ids':ids,'evidence_paths':x['evidence_paths'],'numerical_readiness':'NOT_ESTABLISHED_BY_SCHEMA_OR_A5','future_return_evaluation':{'conditional':True,'status':'WAIT_C5_CONTROLLER_ACCEPTANCE','issue':'QR-ACTION-COVERAGE-001','requirement':'只在未来收益用途连接行动/退出权利，不作为当前信号输入；不得未知终值0/缩短期限；不得因label缺失删除原信号。'},'owner_requirements':sorted(set(['B']+(['D'] if ('fundamentals' in tables or 'holdings' in tables) else [])))})
save('purpose_contracts.json',contracts);save('dependency_gaps.json',{'status':'PARTIAL_NOT_GLOBAL_STAGE5_ACCEPTANCE','gaps':gaps,'shared_open_requirement':'全部795候选需B/D提供当前阶段真实清洗计数/单位/时点/异常范围；A5未读取付费行、未清洗数据、未数值验收。'})
save('interface_requirements.json',{'B':{'fields':sorted(demands['B']),'deliver':'字段按用途切片清洗前后数、类股/时钟/拆股与量价基准、完整历史及窗口缺口定位；无因子计算'},'D':{'fields':sorted(demands['D']),'deliver':'每个公式回退路径的实际可用分支、财年/季度/TTM、币种/单位、PIT修订、发行人类股桥；持仓披露缺口单列，不以45天假定冒称已解决'},'C':{'conditional_use':'future_return_evaluation_only','deliver':'行动单位/拆股相邻关系/已知退出对价、无法解决权利的证券×时间×用途影响，不读取效果'},'controller':'独立签收795用途，A不自签阶段5'})
with (O/'验收覆盖表.csv').open('w',newline='',encoding='utf-8-sig') as f:
 w=csv.writer(f);w.writerow(['source_id','cohort','frozen_support_status','data_use_status','axes','gap_ids','numerical_readiness','controller_stage5_acceptance'])
 for z in contracts:w.writerow([z['source_id'],z['cohort'],z['frozen_support_status'],z['data_use_status'],'|'.join(z['axes']),'|'.join(z['gap_ids']),z['numerical_readiness'],'未签收'])
manifest=[{'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in inputs]
save('input_manifest.json',manifest)
counts={'entries':len(contracts),'cohorts':dict(collections.Counter(z['cohort'] for z in contracts)),'original_classification':dict(collections.Counter(z['frozen_support_status'] for z in contracts)),'purpose_status':dict(collections.Counter(z['data_use_status'] for z in contracts)),'gap_rows':len(gaps),'source_rows_before':len(m),'contract_rows_after':len(contracts),'paid_rows_read':0,'paid_rows_cleaned':0,'new_factor_values':0,'scores':0,'effects':0,'status':'PASS_ID_COVERAGE_ONLY; PARTIAL_DATA_READINESS'}
save('coverage_report.json',counts);print(json.dumps(counts,ensure_ascii=False))
