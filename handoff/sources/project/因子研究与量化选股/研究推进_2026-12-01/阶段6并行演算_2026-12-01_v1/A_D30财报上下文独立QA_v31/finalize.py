from pathlib import Path
from collections import Counter
import json,hashlib,os
A=Path(__file__).resolve().parent;D=A.parent/'D_财报155共享上下文适配_v30'
def load(p):return json.loads(p.read_text())
def save(n,x):(A/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
bind=load(A/'producer_binding.json');drift=[]
for e in bind['bindings']:
 p=Path(e['path']);s=p.stat()
 if(s.st_size,s.st_mtime_ns)!=(e['bytes'],e['mtime_ns']):drift.append(str(p))
assert not drift,drift
assert hashlib.sha256((D/'CODE_READY.json').read_bytes()).hexdigest()==bind['CODE_READY_SHA256']
specs=load(D/'specs.json')['records'];calls=load(A/'independent_artificial/own_calls.json');states={}
for sid in specs:states[sid]=Counter(r['state']for r in calls if r['source_id']==sid)
assert len(states)==155 and all(sum(v.values())==4 for v in states.values())
qids=sorted(s for s,r in specs.items()if r.get('style')=='quarter8');fids=sorted(s for s,r in specs.items()if r['kind']=='finance');assetids=sorted(s for s,r in specs.items()if r['kind']=='asset_native'and s!='OSAP:2026.10:AssetGrowth')
findings=[dict(id='A31-D30-QUARTER-CACHE-GAP-STATE',severity='P1_LOCAL_BOUNDARY_NEEDS_DISPOSITION',status='REPRODUCED_NOT_FIXED',producer_file=str(D/'fiscal_context.py'),lines=[181,183,193,196],proven_sources=['OSAP:2026.10:GPlag_q','OSAP:2026.10:rd_sale_q'],shared_potential_scope=qids,observation='Declared required quarterly report absent from physical facts/asof selection is skipped without a gap marker. Required missing grid then returns SOURCE_NULL; explicit HELD_UNKNOWN same-row input returns HELD.',proof='focused_probe_result.json; own nonconstant fixture, exact same declared report catalog, matched current/lag12 dependency windows',impact='Unknown/cache omission can be labelled author sourceNULL. This violates advertised distinction unless caller guarantees and separately certifies logical no-asof-row rather than physical omission.',minimum_fix_or_scope='Controller choose explicit catalog/selection-state contract: distinguish verified no-asof/source-join absence from CACHE_GAP/unknown filing. Unknown relevant intervals must retain HELD/reject or an explicit state; never blanket null_zero. Scope independent annual/mathematical branches can continue.',not_claimed='No actual REAL case affected proved; no D source changes, no global155 mathematical rejection.'),dict(id='A31-D30-MERGE-CONSERVATIVE-DOMAIN',severity='P2_EXPLICIT_PROFILE_ADOPTION_REQUIRED',status='REPRODUCED_DECLARED_RESTRICTION',producer_file=str(D/'fiscal_context.py'),lines=[167,170,238,241],proven_sources=['JKP153:cash_at'],shared_potential_scope=fids+assetids,observation='A rejected older annual branch forces totalHELD despite a strictly newer finitequarterly result. Existing merge picks quarterly whether unknownannual value would beNULL or anyfinite amount; output is already decisive.',independent_answer='2007/11257 for own2020-06 quarterly cash/assets; D30 HELD aftermerge',impact='Conservative profile restricts valid source-priority domain. README explicitly discloses this profile; not an undeclared wrong finite number, but cannot claim original merge-equivalent availability.',minimum_fix_or_scope='Either controller explicitly adopts resolved-both-branches-only project profile, or use branch-priority dependency proof to ignore nondecisive older badbranch while retaining latestbad protection for decisive/ambiguous branch. Do not solve by treating allunknown asNULL.',legal_cases_checked=['annual-only declared catalog returnsfinite','noncalendar JuneFY annual returnsexactratio'],not_claimed='No blanket rule to release allbadquarterly/annual inputs; actualbranchdependence mustbe checked.' )]
save('findings.json',dict(verdict='PARTIAL_PUBLIC_ARTIFICIAL_QA_TWO_LOCAL_FINDINGS_NO_GENERAL_PASS',findings=findings,producer_changes=0,controller_decision_required=True))
source_matrix=[]
for sid,r in specs.items():
 source_matrix.append(dict(source_id=sid,source_version=r['source_version'],project_version=r['project_version'],group=r['group'],style=r['style'],kind=r['kind'],context_style=r.get('context_style'),strict_four_quarters=r['strict_four_quarters'],dimensions=r['dimensions'],pure_kernel_operator=r['operator'],pure_context=r['context'],own_artificial_calls=4,own_states=dict(states[sid]),independent_math_reproof_scope='14literal definitions+2quarterstatistics across4contexts; others reuseexistingfrozenkernels, not155newproofs',local_findings=[x['id']for x in findings if sid in x['shared_potential_scope']],REAL_tested=False,B_integration_tested=False))
save('source155_coverage.json',dict(rows=source_matrix,exact155=True,REAL_cases=0,formal_math_increment=0))
result=load(A/'independent_artificial/result.json');prod=load(A/'producer_replay/artificial_results.json');stats=load(A/'statistics_independent_answers.json')
save('qa_result.json',dict(status='PARTIAL_WITH_TWO_LOCAL_SCOPE_FINDINGS',producer_CODE_READY_SHA256=bind['CODE_READY_SHA256'],producer_manifest_SHA256=bind['manifest_SHA256'],frozen_delivery_verified=19,public_inputs_verified=68,producer_replay=dict(checks=prod['checks'],calls=prod['calls'],source_ids=155,paid_reads=0),independent_own_fixture=result,additional_quarterly_statistics_independent_answers=stats['checks'],total_independent_scalar_answers=64,independent_math_source_definitions=16,focused_boundary_outputs=6,producer_postread_stat_drift=drift,findings=2,new_REAL_reads=0,effect_tests=0,math_count_increment=0,B_writes=0,D_writes=0,controller_signoff=None))
save('scope_execution_receipt.json',dict(actual_exit=0,finalizer_PID=os.getpid(),commands=['.venv-qlib/bin/python -B <D30>/test_fiscal.py --output-dir <A31>/producer_replay','.venv-qlib/bin/python -B <A31>/independent_qa.py','.venv-qlib/bin/python -B <A31>/focused_probes.py','.venv-qlib/bin/python -B <A31>/statistics_oracle.py'],producer_replay_tool='88565e exit0',independent_success_tool='b23d6b exit0',independent_success_PID=76724,independent_first_attempt='c36262 exit1: ownfixture removed catalogquarter forbothIDs but correspondingfactonlyforoneID; preserved originalscript+failure, repaired ownfixture only, no producer error attributed',focused_tool='d1bd5b exit0',statistics_tool='1c16e8 exit0',only_ARTIFICIAL_input=True,old_REAL_results_or_trace_reads=0,producer_artificial_frozen_outputs='hash-only beforeQA, never answers',external_model_calls=0,external_review_choice='Deterministic local Fraction/Decimal and code-path probes suffice for identified boundaries; no extra delegation/model needed.',experience_release='7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919',experience_revision=1,adopted_entries=['BASE-RESPONSE-STYLE','BASE-GOOGLE-ACCOUNT'],compatibility_section_read='/Users/LOCAL_USER/Documents/项目/AI应用产出/全局项目治理/共享技能适配/当前Codex适配.md:共用执行边界、本地基础技能',stop_before_effectiveness=True))
(A/'README.md').write_text('''# A31：D30 财报155上下文独立公开QA

**结论 PARTIAL：公开人工主路径通过，存在两处需中控处置的局部边界，不能签为155任意上下文通用通过。** 没有读取真实数据、旧真实结果或付费trace，也没有改变数学覆盖计数。

## 固定版本与实际验证

D30 CODE_READY SHA `2bcba35620612310156ef5762d1f4b13397157d7a6b0c031461b5fba114294b1`，manifest SHA `b08b3358155a4341be9b1786b902f73e76e6e7a79682f8a4c96d9eaf13b6386b`。19交付及68公开输入pin全部核hash；155个ID与A21 S06精确相等。结束时全部绑定文件bytes/nsmtime未变，D/B未写。

- 原样test_fiscal.py使用--output-dir写A独占目录，exit0，1318检查/620调用通过。此项是重放执行者自查，不当独立答案。
- 自造非恒定资料，两证券、两时期、155source共620调用，1934检查通过；56个Fraction字面答案覆盖14定义，独立选择报告日期并计算资产、季度余额、严格四季流量、12/36月增长与OSAP年度公式。
- 追加8个季度统计答案覆盖另外2定义：两两差平方恒等式算精确样本方差，Decimal120平方根/标准化，对照源核Decimal80，事前atol=rtol=1e-70，全部通过。未扩大原源容差或调seed。
- 最新坏值先选中、不回旧好值；未来修订不回填、同钟冲突tombstone、严格四季缺口、精确财政lag、单位/币种/实体/actual时刻拒绝、max输入时钟均有实际人工检查。

独立主要运行PID76724、exit0、0.596秒、RSS98,025,472bytes。原重放RSS67,551,232bytes。源核复用和每ID版本/窗口类型见source155_coverage.json，不能把16定义独立算术证据外推为155完整公式重新证明。

## 1. 季度缺事实被当作源NULL

定位D30 fiscal_context.py:181–183（row None直接continue）及193–196（无月格之后返回SOURCE_NULL）。自造catalog声明ARQ2020-09-30，但缺物理fact/filing；GPlag_q在202012、rd_sale_q在202112的lag12恰需该区间，均实际返回SOURCE_NULL。同一行改为显式HELD_UNKNOWN则两者返回HELD。

这证明接口无法把缓存缺口/未知filing与已证源中无该行区分。应由中控要求明确selection/catalog状态或限定完整已证无asof事实的输入域；未知相关区间不得直接变源NULL。不得反向把一切真正未披露/源无行都判损坏。8个季度混合source共享此路径，但本轮直接复现两项，未声称8项真实输出均有问题。

focused_probe_result.json给完整成对证据。先前rd_sale_q202012探针因实际读lag12仍有限，该观察保留为未触发对照，不当缺陷证明；随后按真实依赖月份固定上述两个反例，未改公式。

## 2. 年季任一HELD策略限制了原优先规则的合法域

D30 fiscal_context.py:167–170及资产分支相同逻辑，merge之后再anyHELD覆盖。例如2019-12年度最新cash坏值，但2020-06季度cash/assets有效、严格更新：原merge无论旧年度未知值为NULL或任何有限数都应选季度，独立比率2007/11257；D30仍整体HELD。

README已明确这是保守项目资格策略，尚待中控采用，因此不是静默错算一个有限数。但不能称原年季优先合并等价或把所有可合法年度/季度使用一概关闭。中控可明确采用resolved-both-only限定版本，或要求按实际分支优先证明排除非决定性旧坏分支。最新决定性坏分支/歧义继续保持held。

合法年度独占catalog和June财年供数均返回精确有限值，说明不是所有年度路径都拒绝；完整反例见independent_artificial/findings.json，最终问题分级与建议以根目录findings.json为准。

## 交付与限制

qa_result.json为汇总，findings.json为正式局部发现，source155_coverage.json保留全部155去向。所有人工输入/输出、失败现场、独立oracle和代码都在本目录；首次独立脚本失败是A自己的双证券catalog构造错误，原脚本/错误保留，修复后仅重放人工数据，不归咎D。

未运行build_specs，未修改D/B/中控正式文件，未接B API，不测试REAL/Stage5真实guard。此次不调用外部模型，不把本地审查称跨厂商通过。用户有效性测试前停止边界保持：0标签/IC/分组收益/表现筛选/回测效果。问题交中控协调D修复，不自行改producer。
''')
entries=[]
for p in sorted(A.rglob('*')):
 if not p.is_file() or '__pycache__'in p.parts or p.name in ['delivery_manifest.json','DELIVERY_READY.json']:continue
 b=p.read_bytes();entries.append(dict(relative_path=str(p.relative_to(A)),path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()))
save('delivery_manifest.json',dict(status='FROZEN_PARTIAL_QA_WITH_FINDINGS',files=entries,file_count=len(entries),producer_manifest_SHA256=bind['manifest_SHA256'],controller_signoff=None))
p=A/'delivery_manifest.json';b=p.read_bytes();save('DELIVERY_READY.json',dict(status='DELIVERY_FROZEN_PARTIAL',manifest=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),files=len(entries),controller_signoff=None))
print(json.dumps(dict(exit=0,PID=os.getpid(),files=len(entries),manifest_SHA256=hashlib.sha256(b).hexdigest(),producer_drift=drift)))
