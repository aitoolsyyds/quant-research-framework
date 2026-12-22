from pathlib import Path
import json,hashlib,datetime,sys
H=Path(__file__).resolve().parent;N=H.parent

def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(f,x):
 p=H/f;assert not p.exists();p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
b=json.loads((H/'bindings.json').read_text());r=json.loads((H/'artificial_run2/result.json').read_text());deps={}
def add(x):
 if isinstance(x,dict):
  if {'path','bytes','sha256'}<=set(x):
   a=pin(x['path']);assert a['bytes']==x['bytes']and a['sha256']==x['sha256'];deps[a['path']]=a
  else:
   for y in x.values():add(y)
 elif isinstance(x,list):
  for y in x:add(y)
add(b)
for file in [N/'C_参考日期RF五项共享上下文_v37/dependency_bindings.json',N/'C_横截面34共享上下文_v36/code_manifest.json',N/'B_已验月窗财报上下文统一接入_v21/input_manifest.json',N/'B_已验月窗财报上下文统一接入_v21/code_manifest.json']:
 add(json.loads(file.read_text()));deps[str(file)]=pin(file)
for g in b['groups'].values():
 for s in json.loads(Path(g['specs']['path']).read_text()):add(s['binding'].get('kernel_reuse_refs',{}))
for p in [N/'C_横截面34共享上下文_v36/artificial_fixtures.py',N/'C_参考日期RF五项共享上下文_v37/fixtures.py',N/'B_阶段6统一调用_v18/output_handling.py']:deps[str(p)]=pin(p)
write('input_manifest.json',dict(scope='PUBLIC_CODE_SCHEMA_CONTROLLER_ACCEPTANCE_ONLY',files=list(deps.values()),REAL_or_old_value_payload_files=[]))
old=json.loads((N/'B_已验月窗财报上下文统一接入_v21/support_matrix.json').read_text());matrix=[]
for row in old['records']:
 sid=row['source_id'];v=b['records'].get(sid);matrix.append(dict(source_id=sid,new39_status='ARTIFICIAL_ACTUAL_API_CALLED'if v else'NOT_ADAPTED_BY_NEW39',base210_status=row['supplied_ARTIFICIAL'],base210_acceptance='CONTROLLER_QA_PENDING_AT_B22_INTAKE; frozen delegation only',new39_REAL='NOT_SUPPORTED',group=v['group']if v else None,actual_new39_states=r['by_source'].get(sid),core_held=row['core_held']))
assert len(matrix)==533
write('support_matrix.json',dict(records=matrix,new39_actual=39,base210_delegation_only=210,other_sources=284,core_held=6,new_math_count=0,formal_math_counts_owned_by_controller=True))
write('execution_receipt.json',dict(command='.venv-qlib/bin/python -B '+str(H/'test_api.py')+' --output-dir '+str(H/'artificial_run2'),cwd=str(N.parents[2]),PID=r['PID'],session=80182,exit_code=0,tool_completion='0c3ef6',actual_sources=39,output_keys=356,finite=268,sourceNULL=88,payload_rows=2892,payload_bytes=2778257,loader_calls=1,checks=29,seconds=r['seconds'],RSS_bytes=r['RSS_bytes'],output_root_budget=16777216,actual_run_bytes=sum(p.stat().st_size for p in (H/'artificial_run2').rglob('*')if p.is_file()),private_body_reads=0,base210_replayed=0,new_math_count=0,effects=0,final_pin_only_increment=dict(result=pin(H/'pin_increment_result.json'),checks=6,mathematics_replayed=False,scope='Only 4 exact metadata-pin checks before original module load; six checks validate added pins and wrongparams zero-loader, not a rerun of356 on final bytes'),first_failure=dict(session=11491,exit_code=1,error='FeatureRow field-name mismatch in test, not component math',preserved='development_history/failure.json'),metadata_read_error=dict(tool='cd0f61',exit_code=1,error='C36 fixtures.py absent; discovered actual artificial_fixtures.py; no task calculation occurred')))
write('issues_and_limits.json',dict(status='EXECUTOR_PASS_AWAIT_CONTROLLER_QA',issues=[dict(id='B22_TEST_FEATURE_FIELD_NAMES',state='FIXED_RETESTED_EXECUTOR',evidence='development_history and artificial_run2'),dict(id='B22_RUNTIME_DEPENDENCY_METADATA_PINS',state='PRE_FREEZE_HARDENED_6_CHECKS',detail='Final API adds explicit C37 dependency/role contract and C36 context/code_manifest pins; baseline356 retained with code diff. No formula changed.')],limits=['ARTIFICIAL-only. No REAL Stage5 data read/role expansion.','Original C38/C37 own formulas/default parameters/DTOs. Not an independent new math oracle.','B21 unchanged delegated API remains awaiting its own independent QA; no old840 replays.','CS historical rank membership and output decision qualification remain distinct; completeness unknown becomes HELD.','RF uses monthly percent/100/21 only; FF3 bool date mask only. Not actual daily RF or market-return series.','New39 typed rows float inclNULL; component exact_fraction diagnostic retained for CS; not scores.','No arbitrary new formula AST, author-data equivalence, all-history or effects acceptance.']))
(H/'README.md').write_text('''# B22 横截面34与参考RF5统一接入

状态：CODE_READY，执行者人工调用通过，待中控独立验收。B20固定lane、B21冻结字节及C/D数学组件不改。

## 入口

`api.Registry().request(source_id)`生成精确 source/version/project/input_basis/parameters/variant/roles 请求；`api.calculate_supplied(calls, context_headers=..., load_payload=callback)`返回FeatureRow与component diagnostics。新39项均实际经该入口调用。`calculate_210_supplied`仅引用冻结B21入口，未重跑其840条，也不把它的待验状态升级。

context_headers必须逐DTO family声明origin ARTIFICIAL及frequency。family为CS_DAILY、CS_MONTHLY、RF_DAILY，callback一次返回恰对应这些键的字典。原DTO严格schema见冻结C36/context.py及C37/component.py；不把日/月输入混成一种bar，也不把历史排名pool替换为output_ids。总packet最多4096数据行、8MiB逻辑JSON，全部保持人工命名空间。API不读磁盘payload、不写输出，调用者持有内存对象；人工输出根可独立指定，测试落盘统一经v18 OutputRoot 16MiB预算。

C38独立加载C36只修rank缓存时钟，所有数学仍引用已签源组件。RF明确月percent/100/21、FF3 BOOL_DATE_VALIDITY_ONLY；stocks.closeadj价格变化指数、stocks.close拆股单位价、同快照volume分开，AMI金额单位为USD并只乘1e6一次。prc_high不再次复权。actual发布时间不是assumed clock。RF score为completed month，CS日/月份schedule和complete historicalpool按各自DTO原门槛检查。

FeatureRow保留source/version/project、period、signal/latest clock、float声明（NULL同样float）、状态/缺失原因、unit_basis；方向None。CS exact_fraction与pool节点分母、RF参考locator/排除记录保留component receipt。状态VALID→FINITE、NULL→SOURCE_NULL、HELD不混；非有效值不填0。input_manifest_hash为实际人工DTO packet规范序列化SHA，非原始文件SHA。返回完整expected键集相等才成功。

## 实际运行

`.venv-qlib/bin/python -B test_api.py --output-dir <新空独占人工目录>`。PID99031/session80182/exit0；29检查，39项356键：CS日32×4ID×2期=256、CS月2×20ID×2期=80、RF5×2ID×2期=20。268有限/88SOURCE_NULL；2892输入行、2778257B、loader1次；RSS272711680B、约1.42秒，输出1373047B。不同模块交叉CS→RF→CS及反序的所有FeatureRow字段一致；sys.path/aliases恢复。0REAL/旧值/trace/Beta读取、0旧210重放、0新数学计数/效果。

首次测试误用FeatureRow字段名，exit1保留；改为existing original_definition_version/project_definition_version/signal_available_at后通过，未改数学。最终冻结前仅增加4个运行依赖metadata pins；test_pin_increment实际6项通过。保留增量前API字节，356实际运行对应增量前API，最终版只是read-only pin门槛增量，并未把旧run冒称最终版全重跑。中控可按最终版本独立复现。

input_manifest绑定公开依赖、code_manifest绑定当前代码；support_matrix保留533分母，新39及旧210引用状态分开，6核心held拒绝。当前仅249来源有新旧人工lane代码引用，不能称全部527已签数学已支持supplied/REAL。未支持用途不fallback成固定旧案例。用户要求的单因子有效性测试前停止边界保持。
''')
write('code_manifest.json',dict(files=[pin(H/f)for f in ['api.py','bindings.json','build_bindings.py','test_api.py','test_pin_increment.py']],external_public_dependencies=pin(H/'input_manifest.json')))
write('CODE_READY.json',dict(status='CODE_READY_ARTIFICIAL39_ADDITIVE_AWAIT_CONTROLLER_ACCEPTANCE',code_manifest=pin(H/'code_manifest.json'),actual_execution=pin(H/'execution_receipt.json'),support_matrix=pin(H/'support_matrix.json'),scope=dict(CS34=34,RF5=5,REAL=0,old210_replays=0,new_math_count=0,effects=0),base210_frozen=True,final_pin_increment=pin(H/'pin_increment_result.json')))
files=[pin(p)for p in sorted(H.rglob('*'))if p.is_file()and'__pycache__'not in p.parts and p.name!='delivery_manifest.json']
write('delivery_manifest.json',dict(status='FROZEN_EXECUTOR_DELIVERY_PENDING_CONTROLLER_QA',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),files=files,count=len(files),bytes=sum(f['bytes']for f in files)))
print(json.dumps(dict(ready=pin(H/'CODE_READY.json'),manifest=pin(H/'delivery_manifest.json'),files=len(files)),ensure_ascii=False))
