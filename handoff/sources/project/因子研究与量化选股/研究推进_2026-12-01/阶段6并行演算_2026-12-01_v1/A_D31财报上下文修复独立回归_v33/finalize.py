from pathlib import Path
import json,hashlib,os
A=Path(__file__).resolve().parent;D=A.parent/'D_财报155上下文缺失与合并修复_v31'
def load(p):return json.loads(p.read_text())
def save(n,x):(A/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
bind=load(A/'producer_binding.json');drift=[]
for e in bind['bindings']:
 p=Path(e['path']);s=p.stat()
 if (s.st_size,s.st_mtime_ns)!=(e['bytes'],e['mtime_ns']):drift.append(str(p))
assert not drift
rep=load(D/'repair_inputs.json');rp=[]
for e in rep['files']:
 p=Path(e['path']);b=p.read_bytes();assert len(b)==e['bytes'] and hashlib.sha256(b).hexdigest()==e['sha256'];rp.append(e)
save('repair_input_binding_checks.json',dict(status='PASS',files=rp,old_A31_and_D30_written=False,REAL_reads=0))
new=load(A/'independent_artificial/result.json');stat=load(A/'statistics_independent_answers.json');matrix=load(A/'merge_independent_result.json');assert new['calls']==620 and new['source_ids']==155 and len(matrix['rows'])==75 and stat['checks']==8
spec=load(D/'specs.json')['records'];batch=load(A.parent/'A_统一引擎全范围接口审查_v21/batch_source_ids.json')['batches'][5]['source_ids'];assert set(spec)==set(batch)and len(spec)==155
save('qa_result.json',dict(status='PASS_D31_SCOPED_PUBLIC_ARTIFICIAL_REGRESSION',fixed_issues=['A31-D30-QUARTER-CACHE-GAP-STATE','A31-D30-MERGE-CONSERVATIVE-DOMAIN'],producer_CODE_READY_SHA256=bind['CODE_READY_SHA256'],producer_manifest_SHA256=bind['manifest_SHA256'],producer_delivery_files=24,original_public_pins=68,repair_input_pins=8,source_count=155,own_nonconstant_calls=620,own_checks=new['checks'],independent_fraction_answers=56,independent_quarter_statistics_answers=8,direct_regression_cases=11,independent_expanded_unknown_merge_cases=75,source_spec_change=False,new_source_math_acceptance=0,REAL_qualification_tested=False,B_API_integration_tested=False,full_source_family_accepted=False,drift=drift,controller_signoff=None))
save('issue_regression_disposition.json',{'scope':'OnlynewD31fixedversionandlistedartificialcontext; oldD30failureandA31frozenretain','issues':[{'id':'A31-D30-QUARTER-CACHE-GAP-STATE','status':'REGRESSION_PASS_FOR_D31_TESTED_DOMAIN','proof':'original GPlag_q202012 and rd_sale_q202112 missing2020Q3 nowHELD with explicit unresolvedcarry bounds; remote2012Q1absence doesnotblockcurrentvalidwindow','limits':'report+3..+8 followsdeclared filingdelay<=6/carry3 projectpolicy, not an independent real-publication fact; B realpurpose/qualitygates untested'},{'id':'A31-D30-MERGE-CONSERVATIVE-DOMAIN','status':'REGRESSION_PASS_FOR_D31_TESTED_DOMAIN','proof':'olderannualbad doesnotblockfresherfinitequarter; olderquarterunknown/futureclockdoesnotblocknewerannual; potentiallypreferred unknownremainsHELD; NULLfallbackretainsbothnecessaryproofs','clock_proof':'dominatedrefs omittedfromtopused/maxclock but retainedindetails; actualat_gr1 casealso checked;75literalpotentialvaluecasespass','limits':'boundtoexistingnativeprojectsource_merge/parameters andexplicitARTIFICIALqualifications; no originalhelper/PIT claim'}],'D30_not_relabelled_pass':True,'controller_closeout_required':True})
save('execution_receipt.json',dict(actual_exit=0,finalizer_PID=os.getpid(),independent_run_PID=new['PID'],independent_seconds=new['seconds'],RSS_bytes=new['RSS_bytes'],commands=['.venv-qlib/bin/python -B <A33>/independent_regression.py','.venv-qlib/bin/python -B <A33>/statistics_oracle.py','.venv-qlib/bin/python -B <A33>/merge_oracle.py'],tools=['1e58a5 exit0','d9f51d exit0'],D_tests_not_used_as_independent_answers=True,D31_D30_A31_written=False,REAL_body_reads=0,effect_tests=0,external_models=0,extra_agents=0,experience_release='7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919',experience_revision=1,adopted_entries=['BASE-RESPONSE-STYLE','BASE-GOOGLE-ACCOUNT'],compatibility_read='当前Codex适配.md 共用执行边界/本地基础技能; unchanged reuse',latest_AGENTS_scope='Codexcore tools/MCP/skills, othermodels asneeded; no providerparity project expansion',stop_before_effectiveness=True))
(A/'README.md').write_text('''# A33：D31财报上下文修复独立回归

**PASS：固定D31版本在本轮公开人工范围内通过独立回归。** 原D30仍保留失败，旧A31/A32不改。此结论不开放REAL/B API、不增加来源数值覆盖，也不证明155全部历史/参数/原作者helper等价。

## 固定输入

D31 CODE_READY SHA `34228e0126f680ebe3ebf90e07c864fbcc63f4dd59c53837d540952e87e529a8`，manifest SHA `d1c7b70f0db86c75a59275e759f7205678b23f6e6c7bd7c8c73c21a2121425b1`。24交付文件、68原公开依赖、8修复输入pin核对；155spec与D30字节相同，与A21 S06精确集合相等。回归结束producer依赖无stat漂移。

## 独立执行

不是仅跑D自评：A33复用A31独立构造方法和算术oracle，在新目录生成同一非恒定人工资料。155 source×2证券×2时期共620调用，全有限；1339检查通过。14个定义的56个Fraction字面答案、另外2个单季统计定义的8个Decimal120答案全部保持。统计仍使用两两差平方恒等式，atol=rtol=1e-70，不放宽原检查。

11个定向回归案例包括：

- 原两个季度缺口反例现在HELD，refs载明未知报告与可能carry区间，未编造filing/native/model钟；窗口外旧缺季度不全局误伤。
- 较旧坏年度不再否决更新有效季度，独立cash/assets仍为2007/11257；坏年度的选择诊断仍保留，不退回旧年度好值。
- 较旧未知季度、较旧季度未来modelclock不再污染更新年度的top-level used/maxclock；诊断分支仍HELD。
- 可能更优的较新季度未知、较新年度未知，以及最新决定性nonreliance仍HELD，不能unknown→NULL。
- 较新季度已证SOURCE_NULL而回退年报时保留双方必要证据；at_gr1实际分支也核对必要引用/精确值。

另自写原merge优先规则，将每个unknown分别展开为NULL、负值、0、正值，以可能输出是否唯一为独立答案，75个组合覆盖新旧同日、0值、NULL和unknown，全部通过。没有用D新resolve函数生成expected。

主要运行PID80481，exit0，0.675秒，RSS94519296bytes；另统计和75组合工具均exit0。证据分别在independent_artificial/result.json、regression_cases.json、statistics_independent_answers.json、merge_independent_result.json。公开组件数学仍沿用被冻结纯核，不将64个独立算术点外推155全公式重新证明。

## 边界及交付

D31的未知季度carry+3..+8是已声明“filing延迟≤6月、carry3”的项目模型域，并非真实发布时间事实。B后续真实资格、字段角色、单位、币种、时钟/预算和统一接口接入需另验；旧NIQ/gross/COP等核心缺口不变。

本轮未执行apply_repair/build_specs，不写D31/D30/A31/B/中控，不读取价格/真实财报/资格表或旧真实trace，不运行效果。A32进一步四行资格投影仍仅为待采用请求，没有因切换任务自动读取。用户单因子有效性测试前停止边界保持。

qa_result.json和issue_regression_disposition.json供中控独立收口，DELIVERY_READY.json绑定当前交付。所有来源验收及正式问题关闭由中控决定，本包不自签全项目通过。
''')
entries=[]
for p in sorted(A.rglob('*')):
 if not p.is_file() or '__pycache__'in p.parts or p.name in ['delivery_manifest.json','DELIVERY_READY.json']:continue
 b=p.read_bytes();entries.append(dict(path=str(p),relative_path=str(p.relative_to(A)),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()))
save('delivery_manifest.json',dict(status='FROZEN_SCOPED_ARTIFICIAL_REGRESSION_PASS_FOR_CONTROLLER',files=entries,file_count=len(entries),producer_manifest_SHA256=bind['manifest_SHA256'],controller_signoff=None));p=A/'delivery_manifest.json';b=p.read_bytes();save('DELIVERY_READY.json',dict(status='DELIVERY_FROZEN',manifest=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),file_count=len(entries),controller_signoff=None));print(json.dumps(dict(files=len(entries),manifest_SHA256=hashlib.sha256(b).hexdigest(),REAL_reads=0,effects=0)))
