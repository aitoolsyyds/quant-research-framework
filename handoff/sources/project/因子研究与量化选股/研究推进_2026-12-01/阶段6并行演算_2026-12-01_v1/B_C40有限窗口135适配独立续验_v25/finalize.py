from pathlib import Path
import json,hashlib,datetime,sys
H=Path(__file__).resolve().parent;N=H.parent;B=N/'B_C39有限窗口135独立QA_v23';C39=N/'C_有限窗口135共享上下文_v39';C40=N/'C_有限窗口整数空值类型修复_v40'
def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(f,x):
 p=H/f;assert not p.exists();p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
r=json.loads((H/'artificial_run1/result.json').read_text());prior=json.loads((B/'qa_run1/result.json').read_text());assert r['exit_code']==0 and r['check_count']==153 and r['non_type_differences']==0
files=[]
for folder in [C39,C40]:
 manifest=folder/'delivery_manifest.json';files.append(pin(manifest))
 for ref in json.loads(manifest.read_text())['files']:
  actual=pin(ref['path']);assert actual['sha256']==ref['sha256']and actual['bytes']==ref['bytes'];files.append(actual)
for f in ['verify.py','metadata_result.json','verify_metadata.py','declared_type_issue.json','probe_declared_types.py','qa_run1/result.json','qa_run1/outputs_ARTIFICIAL.json','qa_run1/source_route_checks.json','qa_run1/input_bindings_before_after.json','qa_run1/open_audit.json','PAUSED_FOR_B24.json']:files.append(pin(B/f))
write('input_manifest.json',dict(scope='C39_C40_PUBLIC_COMPONENTS_AND_PRIOR_ARTIFICIAL_QA_EVIDENCE_ONLY',files=files,REAL_or_old_real_value_files=[]))
write('execution_receipts.json',dict(reused_main=dict(command='.venv-qlib/bin/python -B '+str(B/'verify.py')+' --output-dir '+str(B/'qa_run1'),PID=1347,session=27148,completion_tool='7ac6d7',exit_code=0,actual_sources=135,actual_component_rows=624,actual_checks=321,literal_subset='Fraction SMA/WMA/MOM/ROC/QLIB MA/KMID, nominal price, population skew; dependency and double-clock adapter counterexamples',result=pin(B/'qa_run1/result.json'),seconds=prior['seconds'],RSS_bytes=prior['RSS_bytes']),reused_metadata=dict(command='.venv-qlib/bin/python -B '+str(B/'verify_metadata.py'),completion_tool='a78ae5',exit_code=0,exact_S01_sources=135,lexical_AST_leaf_formula_checks=42,selected135_of_registered548=True,result=pin(B/'metadata_result.json')),new_C40_delta=dict(command='.venv-qlib/bin/python -B '+str(H/'verify_types.py'),PID=r['PID'],completion_tool='282306',exit_code=0,actual_rows=20,checks=153,integer_components=3,actual_type_changes=6,non_type_changes=0,seconds=r['seconds'],RSS_bytes=r['RSS_bytes']),read_audit_clarification=dict(prior_raw_field='qa_run1/result.json REAL_private_opens',actual_entries=['/Library/Frameworks/Python.framework/Versions/3.12/lib/python312.zip']*2,meaning='Two nonexistent optional Python stdlib zip lookup attempts were denied by suffix rule and caught by import machinery. Not successful real-data opens. No alternate-tool/path retry.',classification_proof=pin(B/'metadata_result.json')),REAL_paid_or_old_real_value_trace_Beta_reads=0,math_count_increment=0,effects=0))
write('independent_conclusion.json',dict(status='PASS_SCOPED_SELECTED135_ARTIFICIAL_ADAPTER_WITH_ACTIVE_C40_TYPE_OVERLAY',accepted_scope=['C39 selected exact A21 S01 135 source routes and stored independent624 component outputs','All42 stored expression leaf-name checks plus manual nested-offset/real-leaf counterexamples','v7 separate loaded module instance early/late input clock and call-order isolation','ReturnSkew original15-slot policy:12slotNULL and16slotfinite/population-skew literal','C40 route_id+component_id declared integer fix for FRACTAL two and SQZMOM outSqueeze','20 delta rows preserve every non-scalar_kind field and scope exactly; six old type drifts fixed'],exclusions=['Not all548 parameter routes or arbitrary parameters','Not independent reproof of all underlying technical formulas','Not REAL Stage5 identity/units/calendar permission, B API adoption, all-history or effectiveness','Other shared B21/B22 issues separately handled by B24; not part of this acceptance','User six data-insufficient sources skipped; 533 denominator and current527 scope unchanged'],open_issues=[],historical_issue=dict(id='C39_DECLARED_INTEGER_NULL_HELD_KIND',original_evidence=pin(B/'declared_type_issue.json'),resolved_scope='C40 active new entry only; C39 original frozen bytes remain defective for these metadata branches'),rules='Latest audit-only user rules adopted; no new hooks, authorization binding or completion blocks'))
(H/'README.md').write_text('''# B25：C39人工135项适配与C40类型修复独立续验

结论：限定PASS，待中控最终采用。活跃入口应为C40/component.py，原数学C39委托不变。只对精确S01来源135个选定case成立，不是548路由或全参数、REAL、全历史与效果通过。

## 已完成证据（不重跑）

B23/qa_run1：PID1347/session27148，实际工具7ac6d7 exit0；321项独立检查，135项624分量全部有限，完整source/security/period/component键、类型、时钟、单位角色与原route参数对齐。使用自建ARTIFICIAL新类股和2011起36月逻辑日历1152输入行；约3.386秒，RSS241713152B。另A21精确135集合及42个公式叶字段名检查已保存，135选定case来自548注册路由，不宣称全参数。

重点旧适配独立核验包含：嵌套Log/Greater不作为字段、Corr/Ref真实叶字段不遗漏；量价字段UNKNOWN实际影响相应公式，无关字段不全局AND；v7同窗口两时钟早HELD/晚有效，往返调用全字段一致；ReturnSkew12槽NULL/16槽有效且独立population skew字面值匹配。原135数学仅选代表Fraction字面答案，其余复用已验核，不冒称重证全库。

旧主回执的REAL_private_opens字样记录了两次不存在python312.zip的可选stdlib import查找被后缀审计规则拒绝；不是实际私有数据打开。原字段原样保留，metadata_result给了分类和路径不存在核验，不删失败/不绕过。实际付费或旧真实值读取0。

## 本次必要增量

命令：`.venv-qlib/bin/python -B verify_types.py`。PID4910，tool282306 exit0，153检查、20原/新分量对照。FRACTAL outSwingHigh/outSwingLow与SQZMOM outSqueeze的源int声明按route_id+component_id固定，和None/当前值无关；SQZMOM outMomentum仍float64。有限普通/常数0/严格pivot100/短史NULL/UNKNOWN_HELD皆覆盖。六处旧NULL/HELD类型漂移实际复现、C40全部修正；所有非scalar_kind字段及顶层scope零差异，NULL没有变0。约0.066秒、RSS69730304B。未运行新全135、全548或付费输入。

C39/C40源清单在增量前后逐项绑定不变，input_manifest绑定旧独立脚本、已存624输出和本次源版本。execution_receipts分开记录旧完成/本次增量，不能把624误称本次新运行。B23原PAUSED检查点保留；B25追加续验结论，不回写旧失败。

复现类型增量应在同阶段自己的新独占目录放verify_types.py运行，它只创建自己的artificial_run1，绝不覆盖冻结包。原完整数值脚本仅作为已完成证据，不必为续验重跑。重要读取/风险持久保留；审计模式不新增强制关卡。用户要求单因子有效性测试前停止边界保持，6数据不足来源本轮跳过，无新数据/映射/研究。
''')
write('CODE_READY.json',dict(status='INDEPENDENT_QA_DELIVERY_SCOPED_PASS_AWAIT_CONTROLLER',review=pin(H/'independent_conclusion.json'),executions=pin(H/'execution_receipts.json'),script=pin(H/'verify_types.py'),inputs=pin(H/'input_manifest.json'),new_math_count=0,REAL=0,effects=0))
fs=[pin(p)for p in sorted(H.rglob('*'))if p.is_file()and '__pycache__'not in p.parts and p.name!='delivery_manifest.json'];write('delivery_manifest.json',dict(status='FROZEN_INDEPENDENT_REVIEW',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),files=fs,count=len(fs),bytes=sum(f['bytes']for f in fs)));print(json.dumps(dict(ready=pin(H/'CODE_READY.json'),manifest=pin(H/'delivery_manifest.json'),files=len(fs),bytes=sum(f['bytes']for f in fs)),ensure_ascii=False))
