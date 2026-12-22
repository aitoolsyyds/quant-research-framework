import collections,hashlib,json,subprocess,sys
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;D=P.parent/'D_tax_CCC有限分支缓存诊断_v1'
def pin(f):
 f=Path(f);b=f.read_bytes();return {'path':str(f),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
def read(p,n):return json.loads((p/n).read_text())
def write(p,n,x):(p/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
if(P/'READY.json').exists()or(D/'READY.json').exists():raise FileExistsError('frozen')
C=read(P,'batch_contract.json');R=read(P,'raw_values.json');B=read(P,'branch_values.json');E=read(P,'calculation_evidence.json');X=read(P,'execution.json');O=read(P,'independent_checks.json');receipt=read(P,'run_receipt.json')
for f in read(P,'runtime_bindings.json')['files']:assert pin(f['path'])==f
assert len(R)==1 and len(B)==2 and len(O['merged_checks'])==1 and len(O['branch_checks'])==2;assert all(x['exit']==0 for x in X);assert R[0]['value_status']=='VALID_PROJECT_VARIANT';assert E[0]['exact_rational']=='20157696955/7608';assert R[0]['latest_input_available_at']==R[0]['signal_available_at']=='2015-05-01T20:00:00+00:00';assert R[0]['unit_basis'].startswith('days;')
proc=[]
for x in X:
 q=subprocess.run(['ps','-p',str(x['PID']),'-o','pid=,command='],capture_output=True,text=True);assert q.returncode==1 and not q.stdout.strip();proc.append({'PID':x['PID'],'ps_exit':q.returncode,'stdout':q.stdout})
write(P,'process_readback.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'no_owned_active_processes':True,'checks':proc})
write(P,'delivery_readback.json',{'status':'PASS_LOCAL_CCC_FINITE_NEGATIVE_COGS_EDGE_WAIT_CONTROLLER','source_id':R[0]['source_id'],'security_id':R[0]['security_id'],'period_id':R[0]['period_id'],'value_exact':'20157696955/7608','unit':'days_original365convention','merged_keys':1,'branch_keys':2,'merged_branch':'ARQ','ARY':'SOURCE_DEFINED_NULL','ARQ':'VALID_PROJECT_DIRECT_BRANCH','finite_branch_selection':'earliestdeclaredgridcase; purposeprogrambranchcoverageonly,notresearchpopulation','input_quality_pairs':len(read(P,'field_purpose_evidence.json')['quality_pairs']),'RSS_bytes':receipt['peak_RSS_bytes'],'source_fact_reads':0,'source_quality_reads':0,'actual_execution':X,'limits':['COGS4Q=-1negativeandnearzero; positiveCCCcomesfromsubtractingnegativeapdays. NotnormalpositiveCOGS economicallyrepresentativecase.','Originalden!=0allowsnegativecogs; nativevalueexactandqualityvalid, notassetgrowth/FX/accountingfull-equivalenceproof.','Signal/modelmaxequalsdecisionclock, neverfuture; assumednativepublicationnotactualtime.','Noeffectsample/IC/returns; authorfullpreparerequivalenceunproved.']})
write(P,'input_manifest.json',{'runtime':pin(P/'runtime_bindings.json'),'diagnostic_contract':C['branch_coverage_selection']['declared_search'],'diagnostic_results':C['branch_coverage_selection']['diagnostic'],'source':C['public_source'],'selected108cache':C['input_cache'],'quality':C['quality_cache'],'native_guard_actual':pin(P/'actual_guard_evidence.json'),'component_rebuild':pin(P/'component_diagnostics.json')})
(P/'README.md').write_text('''# V13 CCC真实有限分支

本地独立数值核对PASS，待根验收。仅程序分支覆盖，不是效果研究或代表性样本。

预先声明201401..202012月度候选网格、固定3ID、按来源/ID取最早有效分支；504布尔检查只找到CCC三个时间延续命中，均同一108939/2014-12-31季度报告。依声明选最早201504、signal2015-05-01T20:00Z，独立合同固定后才运行真实因子值。tax_pi未找到有限分支，仍pending。

实际生产22923/独立oracle22925均exit0，1合并/2分支匹配：年度NULL、季度有限，精确值20157696955/7608天。35字段质量/来源时钟配对；真实guard+NativeCache执行，nextsession可用与4月模型max恰等于decision，未提前。

该值约265万天，原因是4QCOGS=-1，inventory_days=-2867440，payables_days=-5516975，receivables_days=34675/7608；相减产生很大正CCC。源代码只要求COGS非0，并未排除负数。保持源分支，不把负分母改正、不截尾，不声称这是正常正COGS经营周转样例。原始经济解释/财报注释、历史币种FX和Compustat全准备器仍未证明。初版分项说明把数量级错归因于sales，读回实际成分后已更正，金额和公式未变，component_diagnostics.json保留说明。

源字面公式与独立Fraction/Decimal80、年季月格/累计/选择/clock均核。source事实/quality读取0，RSS390086656，2线程。人工边界复用根已验V11的22检查和源NULL增量，不冒称本次新跑全部人工测试。

所有旧V10/V11包不改。无labels、IC、score、returns或backtest。消费入口raw_values.json，单位days已在本批生产前正确固定，无旧unitoverlay依赖。
''')
results=read(D,'diagnostic_results.json');tax=[r for r in results['checks']if r['source_id'].endswith('tax_pi')];write(D,'tax_pi_gap_summary.json',{'status':'NO_FINITE_BRANCH_IN_DECLARED_CACHE_GRID','checks':len(tax),'finite_hits':sum(r['finite_branch_predicate']for r in tax),'overlapping_reason_counts':dict(collections.Counter(reason for r in tax for reason in r['reason_summary'])),'gap':'No thenavailable cached annualorstrict4Q positivePI withvalidtax underdeclaredgrid; includesPI<=0, missing4Q/activehistory. DoesnotproveallsourcehistorylackspositivePI.','original_source_newscan_needed_now':False,'no_imputed_positive_denominator':True})
(D/'README.md').write_text('''# tax_pi/CCC 缓存内分支诊断

诊断合同先声明84月×3ID×2source=504个布尔检查，仅读现有108cache/质量，不扫描源事实。非效果选样：按声明取最早满足有限分支的日期。只输出谓词与输入引用，真实值另由V13冻结合同后生成。

CCC3个延续期命中同一ARQ报告，最早201504；tax_pi252检查无有限命中，精确重叠原因在tax_pi_gap_summary.json。不能泛称源表没数据。

诊断自身不是nativepacket验收，最终CCCcase执行真实Stage5guard/native时点版本核。固定3ID存在两条2024/2026非依赖公告，均晚于本候选网格最大clock2021-01-04；不未来回填阻断，metadata实际asof检查另存。初次用总条数应为0的错误断言已明确留档并纠正为网格当时可用数0，不改变诊断或选样结果。

无输出因子值/评分/收益/效果，无原fact/quality读取。此目录与V13来源绑定分别冻结。
''')
for directory,status in [(D,'FROZEN_CACHE_BRANCH_DIAGNOSTIC'),(P,'FROZEN_CCC_FINITE_EDGE_WAIT_CONTROLLER')]:
 files=[pin(f)for f in sorted(directory.iterdir())if f.is_file()and f.name not in('delivery_manifest.json','READY.json')];write(directory,'delivery_manifest.json',{'status':status,'files':files});write(directory,'READY.json',{'status':status,'manifest':pin(directory/'delivery_manifest.json'),'formal_coverage_self_increment':False})
 for f in files:assert pin(f['path'])==f
 print(json.dumps({'directory':directory.name,'files':len(files),'manifest_sha256':pin(directory/'delivery_manifest.json')['sha256']},ensure_ascii=False))
