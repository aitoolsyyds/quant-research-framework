"""Freeze these three completed deliveries only; no source reads or formula replay."""
import collections,hashlib,json,subprocess,sys
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
BASE=Path(__file__).resolve().parent.parent;BOARD=BASE.parents[1]
def pin(f):
 f=Path(f);b=f.read_bytes();return {'path':str(f),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
def read(p,n):return json.loads((p/n).read_text())
def write(p,n,x):(p/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def freeze(p,status):
 files=[pin(f)for f in sorted(p.iterdir())if f.is_file()and f.name not in('delivery_manifest.json','READY.json')];write(p,'delivery_manifest.json',{'status':status,'files':files});write(p,'READY.json',{'status':status,'manifest':pin(p/'delivery_manifest.json'),'formal_coverage_self_increment':False})
 for f in files:assert pin(f['path'])==f
 print(json.dumps({'directory':p.name,'files':len(files),'manifest_sha256':pin(p/'delivery_manifest.json')['sha256']},ensure_ascii=False))
for name,nkeys,nbranches in [('D_JKP净融资派现算子_v15',36,72),('D_dsale_dinv真实有限分支_v16',1,2),('D_tax_pi真实有限分支_v17',1,2)]:
 p=BASE/name
 if(p/'READY.json').exists():raise FileExistsError('frozen:'+str(p))
 C=read(p,'batch_contract.json');R=read(p,'raw_values.json');B=read(p,'branch_values.json');E=read(p,'calculation_evidence.json');X=read(p,'execution.json');O=read(p,'independent_checks.json');receipt=read(p,'run_receipt.json');Q=read(p,'field_purpose_evidence.json');M=read(p,'manual_checks.json')
 for f in read(p,'runtime_bindings.json')['files']:assert pin(f['path'])==f
 assert all(x['exit']==0 for x in X)and len(R)==nkeys and len(B)==nbranches;assert len(O['merged_checks'])==nkeys and len(O['branch_checks'])==nbranches;assert all(r['latest_input_available_at']==e['effective_available_at']for r,e in zip(R,E));proc=[]
 for x in X:
  q=subprocess.run(['ps','-p',str(x['PID']),'-o','pid=,command='],capture_output=True,text=True);assert q.returncode==1 and not q.stdout.strip();proc.append({'PID':x['PID'],'ps_exit':q.returncode,'stdout':q.stdout})
 write(p,'process_readback.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'no_owned_active_processes':True,'checks':proc})
 cover=[]
 for s in C['sources']:
  rr=[r for r in R if r['source_id']==s['source_id']];cover.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':len(rr),'finite':sum(r['raw_value']is not None for r in rr),'statuses':dict(collections.Counter(r['value_status']for r in rr)),'controller_acceptance':'PENDING','author_equivalence':False})
 write(p,'formula_coverage.json',cover);write(p,'null_diagnostics.json',[{'source_id':r['source_id'],'security_id':r['security_id'],'state':r['value_status'],'reasons':r['reason_codes']}for r in R if r['raw_value']is None])
 write(p,'delivery_readback.json',{'status':'PASS_LOCAL_SCOPED_CASES_WAIT_CONTROLLER','source_IDs':len(C['sources']),'merged_keys':nkeys,'branch_keys':nbranches,'statuses':dict(collections.Counter(r['value_status']for r in R)),'IDs_with_real_finite':sum(c['finite']>0 for c in cover),'manual_checks':len(M['checks']),'manual_checks_reused':M.get('reused_from'),'field_quality_pairs':len(Q['quality_pairs']),'native_fact_pointers':len(Q['native_facts']),'merged_dimensions':dict(collections.Counter(e['merged_dimension']for e in E)),'actual_execution':X,'RSS_bytes':receipt['peak_RSS_bytes'],'source_fact_reads':0,'source_quality_reads':0,'author_equivalence':False,'source_assumed_not_actual_intraday_clock':True})
 write(p,'input_manifest.json',{'runtime':pin(p/'runtime_bindings.json'),'cache':C['input_cache'],'quality':C['quality_cache'],'source_refs':C['source_refs'],'source':C['public_source'],'quality_acceptance':C['quality_acceptance'],'reuse':C['reuse_boundary'],'finalizer':pin(Path(__file__).resolve()),'source_body_reads':0})
 if name.endswith('v15'):
  assert all(c['finite']>0 for c in cover);summary=read(BASE/'D_财报计算扩展_v1/shared33_cache_v1','selected_field_summary.json');div=next(x for x in summary if x['field']=='ncfdiv');assert div['zero']==96 and div['negative']==0
  write(p,'real_branch_limits.json',{'status':'NATIVE_PROJECT_CASES_ONLY','ncfdiv_summary':div,'nonzero_dividend_sign_real_cases':0,'nonzero_dividend_sign_artificial_only':True,'gross_eqpo_notimplemented':True,'provider_zero_mayimputed_notproofnoactivity':True,'originalcommonpreferred_grosscomponentpreparer_notproved':True,'missing_NCF_helper_notfill0':True})
  routes=read(BASE/'D_JKP预期现金流算子_v14','coverage_routes_169_current.json');accepted14=json.loads((BOARD/'中控/新中控接手_2026-12-01/JKP预期现金流16项真实计算中控验收_v1.json').read_text());ids=set(accepted14['source_ids']);assert len(ids)==16;new={s['source_id']for s in C['sources']}
  for row in routes['rows']:
   if row['source_id']in ids:row['route']='V14_16_SCOPED_PROJECT_CONTROLLER_ACCEPTED'
   if row['source_id']in new:row['route']='V15_12_NATIVE_COMMON_CASHFLOW_CASES_WAIT_CONTROLLER'
   if row['source_id']=='JKP153:dsale_dinv':row['route']='V16_ONE_DECLARED_DATE_FINITE_CASE_WAIT_CONTROLLER'
   if row['source_id']=='JKP-EXT251:tax_pi':row['route']='V17_ACCEPTED_AAPL_INPUT_NATIVE_EBT_TAX_CASE_WAIT_CONTROLLER'
  routes['counts']={'original_D_partition':169,'controller_scoped_accepted_asofV14':137,'remaining_asof_root':32,'V15_pending_IDs':12,'V16_dsale_dinv_pending':1,'V17_tax_pi_pending':1,'other_remaining_IDs':18};routes['note']='CountsfromrootV14andCCCscope; noformalselfincrementfornewcases. Readcurrentrootreceiptsforpostdeliveryadoption.';write(p,'coverage_routes_169_current.json',routes)
  (p/'README.md').write_text('''# V15 原生净融资/净派现12项目变体

本地核对完成，待根独立采用。36合并/72年季分支，28有限/8当前缓存缺口，12项至少1真实有限案例。生产27513/独立oracle27520均exit0，22人工检查PASS，RSS397017088bytes；原fact/quality读取0。字段与枚举/时钟逐项留痕。

季度3个native现金流分别严格连续四季累计，资产不累计。eqnetis=ncfcommon，dbnetis=ncfdebt，netis=ncfcommon+ncfdebt，eqnpo=-ncfdiv-ncfcommon；_at按原mode1非0资产，_gr1a/gr3a用12/36日历月差/当前正资产。nativeNULL不填0，原gross/helperfallback未绑定即held。正NCFDiv作为符号/回转未明分支held。

这是有名项目变体，保留原sourceID但绝不声称原CompustatSSTK/PRSTKC/PURTSHR及common+preferred/dividend准备器等价。官方缓存字段卡证明nativecommon为净流，不可反推出毛回购；eqpo两项不在本组，禁止max(-netcommon,0)捷径。供应商0可能是无法取得/推定时填入，留为源0但不声称无经济活动。真实108缓存NCFDiv为96zero/12NULL，所有非零股息符号分支仅人工测试，不伪造真实派息。

独立oracle不导入producer/算子/财务核，从Decimal缓存重建最新可用、fiscal4Q、报告月格/count、字面Fraction表达式、年季合并及combinedmax时钟。历史实际币种FX、完整作者helper和全时期未证。没有融资效果、收益、标签、IC、score、回测。

169队列完整保留；当前根已137有限范围签收，本组12+dsale_dinv1+tax_pi1待审，另外18项保留。不得凭运行自行增加正式覆盖。
''')
 elif name.endswith('v16'):
  assert E[0]['exact_rational']=='116506/25195'and E[0]['merged_dimension']=='ARY';assert B[1]['state']=='MISSING_CACHE_DEPENDENCY';(p/'README.md').write_text('''# V16 dsale_dinv真实有限分支

仅程序分支补证，不是效果样本。预先声明201401..202012×固定3ID网格252谓词检查，依最早日期选择108939/201604/2016-05-02T20:00Z。冻结case合同后计算，未换字段或填缺。

生产27840/oracle27846均exit0，1合并/2分支匹配，年度精确值116506/25195，季度仍MISSING_CACHE_DEPENDENCY。有效时钟max恰等decision。sourceCE=current/((lag12+lag24)/2)-1；两旧值严格和>0，count>24，不是12月单lag增长，也不套mean_year一端回退。29人工检查来自已签收V14，明确复用没有冒称新跑。原fact/quality读取0。

本例补的是既有202012缺有限案例的特定年报分支，仍不证明全时期/完整Compustat准备器/FX等价；季度缓存缺口保留，不把它叫源全历史缺失。无效样本筛选研究收益，无IC/标签/回测。
''')
 else:
  assert E[0]['exact_rational']=='10481/65737'and E[0]['merged_dimension']=='ARY';assert all(b['state']=='VALID_PROJECT_DIRECT_BRANCH'for b in B);(p/'README.md').write_text('''# V17 AAPL native EBT/TAX真实有限案例

已签收五行输入后，固定AAPL199059/202001/2020-02-03T21:00Z，具名SHARADAR_NATIVE_EBT_TAX项目分支：EBT>0才TAX/EBT。原CompustatPI_x完整fallback/组成与FX仍未等价。

生产28051/oracle28052均exit0；1合并/2分支均有限，精确10481/65737。ARY年度与ARQ四季结果一致，报告日同为2019-09-28，按同日年度优先，未按值择优。6项新人工检查通过，包含正/负/0税费、0/负PI源NULL、同日年度0保留。

只读根已签收的selected_facts5行、quality5行和源refs；未重读208投影。Native核时点与财政连续性再次实际消费，combinedmax恰为2020-02-03T21:00Z。public_date是源申报DAY，不是盘中发布时间；Native.available_at是批准假设，真实published/availabletimestamp未知。对2019Sep报告加4月模型后才进入本期，2019Dec季度不在此时模型窗口。

实际values/质量/身份/ledger由已签收输入绑定，旧投影exit1及local恢复exit0不隐藏。此包数值待根独立验收，不凭输入或自身运行自加正式因子计数，无收益/IC/score/labels/backtest。
''')
 freeze(p,'FROZEN_SCOPED_REAL_PROJECT_CASES_WAIT_CONTROLLER')
# Predicate diagnostic kept separately; never turns date-search into effectiveness evidence.
p=BASE/'D_dsale_dinv缓存窗口诊断_v1';d=read(p,'diagnostic_results.json');write(p,'readback.json',{'status':'COMPLETE_DECLARED_CACHE_ONLY_PREDICATE_SEARCH','actual_command':'.venv-qlib/bin/python -B '+str(p/'diagnose.py'),'actual_exit':0,'candidate_checks':252,'finite_hits':12,'earliest_case':d['earliest_cases'][0],'raw_factor_values_emitted':0,'original_source_body_reads':0,'native_final_case_guard_required_and_executed_inV16':True,'future_nonreliance_notused':'samefixed3nativeids2014..2020grid; referalreadyverifiedfuture2024/2026noticeproofinD_tax_CCCdiagnostic'})
(p/'README.md').write_text('dsale_dinv诊断先声明84个月×3固定ID网格，252布尔检查、12有效延续期，同一最早108939/201604年度报告。只用旧108缓存与已验quality；源CE旧库存12+24严格正且revenueCE齐备，不改字段填缺。仅程序分支覆盖，不是效果样本；后续V16新合同固定后才计算真实值。没有新的源表/质量投影。\n');freeze(p,'FROZEN_CACHE_PREDICATE_ONLY_NOT_FACTOR_EFFECT_SAMPLE')
