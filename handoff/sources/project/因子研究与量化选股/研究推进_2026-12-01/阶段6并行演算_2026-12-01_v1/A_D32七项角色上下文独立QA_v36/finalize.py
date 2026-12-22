from pathlib import Path
import json,hashlib,os
A=Path(__file__).resolve().parent;D=A.parent/'D_有符号角色七项共享上下文_v32'
def load(p):return json.loads(p.read_text())
def save(n,x):(A/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
b=load(A/'producer_binding.json');drift=[]
for e in b['bindings']:
 p=Path(e['path']);s=p.stat()
 if(s.st_size,s.st_mtime_ns)!=(e['bytes'],e['mtime_ns']):drift.append(str(p))
assert not drift
assert hashlib.sha256((D/'CODE_READY.json').read_bytes()).hexdigest()==b['CODE_READY_SHA256']
r=load(A/'own_artificial/result.json');sup=load(A/'supplement_results.json');s=load(D/'specs.json')['records'];assert len(s)==7 and r['branch_Fraction_answers']==56 and r['merged_Fraction_answers']==28
save('qa_result.json',dict(status='PASS_D32_SCOPED_PUBLIC_ARTIFICIAL_INDEPENDENT_QA',source_ids=sorted(s),CODE_READY_SHA256=b['CODE_READY_SHA256'],producer_manifest_SHA256=b['manifest_SHA256'],producer_files=27,public_pins=81,own_main_outputs=28,own_checks=r['checks'],own_branch_Fraction_answers=56,own_merged_Fraction_answers=28,preflight_batches=25,supplemental_boundaries=len(sup['checks']),producer_stat_drift=drift,core6_unlocked=0,REAL_stage5_or_B_API_tested=False,full_source_family_accepted=False,source_count_increment=0,effects=0,controller_signoff=None))
save('source7_coverage.json',dict(rows=[dict(source_id=sid,source_version=x['source_version'],project_version=x['project_version'],role_bindings=x['role_bindings'],pure_operator=x['operator'],pure_context=x['context'],base_context='D31 artificial fiscal/asof, same pinned base_entry',own_Fraction_branch_cases=8,own_Fraction_merged_cases=4,scope='ARTIFICIAL USD issuer amount scale0; exact signed native operand semantics, no real gate expansion',REAL_tested=False)for sid,x in s.items()],exactS07=True))
save('execution_receipt.json',dict(exit=0,finalizer_PID=os.getpid(),main_PID=r['PID'],main_seconds=r['seconds'],main_RSS_bytes=r['RSS_bytes'],commands=['.venv-qlib/bin/python -B <A36>/independent_qa.py','.venv-qlib/bin/python -B <A36>/supplement.py'],main_tool='73d6ae exit0',supplement_tool='cd1a94 exit0',owned_report_serialization_failure='3b976d: assertions ran, Fraction JSON default absent; originalcode/errorpreserved; ownedserializer corrected only',producer_modified=False,old_A31_A33_modified=False,B_API_modified=False,original_data_or_result_trace_body_reads=0,external_calls=0,effect_tests=0,experience_release='7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919',experience_revision=1,adopted_entries=['BASE-RESPONSE-STYLE','BASE-GOOGLE-ACCOUNT'],compatibility_scope='currentCodex commonexecution/localbasics previouslyread, unchanged reuse',latest_AGENTS='2026-12-02 Codexcore, modelsasneeded only; no parityexpansion',stop_before_effectiveness=True))
(A/'README.md').write_text('''# A36：D32 七项有符号角色上下文独立QA

**PASS：固定D32版本的公开人工调用及下列边界。** 七项为已签具名native操作数版本，不增加数学覆盖，不开放原作者全准备器/REAL/B API/效果研究。

## 版本与复用

CODE_READY SHA `2bc468c2ea201729c0cd95a19f45535884adbdda23cbfd9bb40e64bb9279bc2c`；producer manifest SHA `d7bce55a0323251c2aabd5caa0ebdaa0d1008113cc27f00f9fa4be5c9f4e362f`。27交付/81公开输入pin全部核对，七ID与A21 S07精确相等；结束stat无漂移。实际复用D_经营七项角色修正实现_v20纯核和已验D31人工上下文；这里的V20角色源包不是B v20统一发布验收。

source7_coverage.json逐项保留来源/具名项目版本、有效字段角色与纯核路径。OP=EBITDA+源允许prepared NULL的RD→0；TOTAL_COST=COR+OPEX；OPE=EBITDA−利息。未把opinc/nativeNI/净回购换入，不实例化旧真实SignedRoleDelta去读source refs。

## 独立答案与门槛实测

A独立构造非恒定两证券×两评分月资料：年流量/季度离散流量、期末余额明确分开，季度流量精确四季求和、余额不相加。28合并输出、56年/季分支Fraction答案、28合并Fraction答案全部精确相等，覆盖当前/lag12资产、12/36月费用增长和OPE变化。不是读取D自测expected，也没有跑真实缓存。

189项检查、25个实际loader计数批次通过：

- 错角色/源版本/项目版本/目的/period/naive信号/未知实体仅拒对应请求；全拒绝loader0次。
- OPEX字段双缩放、每股/类股单位、未知币种，只拒实际需要它的3请求，其他4继续；ART冒充ARQ全拒绝且loader0次。
- 全六held来源（COP两项、NIQ、gross两项、JKPage）实际拒绝，loader0次，没有解除corehold。
- 只有源允许的prepared RD SOURCE_MISSING→0；HELD_UNKNOWN和nonreliance保持OP两项HELD，不影响无关字段定义；有效零仍是数值。
- 负OP分子/负当前总费用不取abs，原增长可小于−1；非正滞后总费用和零资产按源分支NULL，负at_x未绑定helper仍HELD；缺季不压缩为三季，缺12/36月历史不补值。
- 错payload issuer只拒该证券，另一证券继续。每个request_id和顺序保留，单次loader服务所有合格调用，每证券两个signal只两次asof选择。顶层时钟直接与逐used refs的max核对。

追加4边界通过：Q4缺RD的未绑定回退仍HELD不能吞成0；旧总费用恰为0返回源NULL；最新坏EBITDA修订不回旧好值、仅影响真实依赖EBITDA的四项；必要未来modelclock保持HELD。

实际主运行PID86292、exit0、0.460秒、RSS62357504bytes。补充脚本首次仅在报告JSON序列化Fraction时失败，原代码/错误已留存；修复A自己的序列化并重放四个人工边界后exit0，D未改。所有人工fixture/答案/receipts与错误现场均在本目录。

## 保留范围

只证明当前ARTIFICIAL、USD issuer scale0、已签角色/原核参数和列明边界。未测真实Stage5、真实身份币种/vintage、B统一API接入、全历史/参数或经济有效性；COP/IBQ/gross等hold继续保留。没有原始数据、旧真实结果/trace读取，没有外部模型或新安装。

A35仍等待B20 CODE_READY和冻结manifest；不得因本组件通过就用旧sourceentry称新source效果通过。正式签收/关闭由中控负责；单因子有效性测试开始前停止。
''')
files=[]
for p in sorted(A.rglob('*')):
 if not p.is_file() or '__pycache__'in p.parts or p.name in ['delivery_manifest.json','DELIVERY_READY.json']:continue
 z=p.read_bytes();files.append(dict(path=str(p),relative_path=str(p.relative_to(A)),bytes=len(z),sha256=hashlib.sha256(z).hexdigest()))
save('delivery_manifest.json',dict(status='FROZEN_SCOPED_PUBLIC_QA_PASS',files=files,file_count=len(files),producer_manifest_SHA256=b['manifest_SHA256'],controller_signoff=None));p=A/'delivery_manifest.json';z=p.read_bytes();save('DELIVERY_READY.json',dict(status='DELIVERY_FROZEN',manifest=str(p),bytes=len(z),sha256=hashlib.sha256(z).hexdigest(),files=len(files),controller_signoff=None));print(json.dumps(dict(files=len(files),manifest_SHA256=hashlib.sha256(z).hexdigest(),REAL_reads=0)))
