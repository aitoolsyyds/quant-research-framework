"""Hash own final artifacts, reusing the14 proof read-buffer hashes.

This is a separate authorized checkpoint-only phase; no D files are opened.
"""
from pathlib import Path
import collections,hashlib,json,resource,time
P=Path(__file__).resolve().parent
if (P/'delivery_manifest.json').exists():raise FileExistsError('frozen delivery; no replay')
start=time.monotonic();read_IO=0;hash_reads=[];pins={}


def load(q):
    global read_IO
    b=q.read_bytes();read_IO+=len(b)
    hash_reads.append({'path':str(q),'bytes':len(b),'action':'onebuffer finalSHA+metadata/summary decode'})
    pins[str(q)]={'path':str(q),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'mtime_ns':q.stat().st_mtime_ns,'hash_origin':'FINAL_SAME_READ_BUFFER'}
    return json.loads(b)


def write(name,obj):
    q=P/name;b=(json.dumps(obj,ensure_ascii=False,indent=2)+'\n').encode();q.write_bytes(b)
    pins[str(q)]={'path':str(q),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'mtime_ns':q.stat().st_mtime_ns,'hash_origin':'VERIFIED_WRITE_BUFFER'}


proof=load(P/'complete_parent_list_proof/result.json')
proof_ledger=load(P/'complete_parent_list_proof/read_ledger.json')
for x in proof_ledger:
    q=Path(x['path']);assert q.is_relative_to(P) and q.stat().st_size==x['bytes']
    pins[str(q)]={**x,'mtime_ns':q.stat().st_mtime_ns,'hash_origin':'REUSED_SHA_FROM_PROOF_HASH_DECODE_SAMEBUFFER'}
original=load(P/'run1/result.json')
execution=load(P/'execution.json')
values=load(P/'run1/independent_values.json')
counts={sid:dict(collections.Counter(r['value_status'] for r in values if r['source_id']==sid)) for sid in sorted({r['source_id']for r in values})}
assert len(values)==5180
del values
write('proof_execution_receipt.json',{'actual_PID':49487,'actual_exit':0,'native_chunk':'037e24','elapsed_seconds':proof['elapsed_seconds'],'proof_code_SHA':'50da564f1b22d78680fe38938eb7d75358fabdf4164ef1115a827957aee3a4dd','one_native_completed_call_no_running_session':True})
write('final_scope_findings.json',{'status':'PASS_SCOPED_INDEPENDENT_MATH_AND_REPRESENTATION_ADDENDUM_WAIT_CONTROLLER',
     'original_run_status':'ISSUES9444 retained unchanged; no rerun or overwritten output',
     'target_rows':5180,'target_counts':counts,'historical_rank_pools':5,'RD_annual_cohorts':12,
     'exact_and_numeric_comparisons':original['comparison_fields'],
     'numeric_outside_frozen_tolerance':0,'maximum_numeric_difference':original['maximum_numeric_difference'],
     'independent120_input_transform_comparisons':original['independent120_comparisons'],'maximum_120_difference':original['maximum_120_difference'],
     'source_ref_encoding':{'field_leaf_differences':9140,'parent_lists':proof['parents'],'annual_unique_field_lists':proof['annual_unique_parents'],'target_lists':proof['parents']-proof['annual_unique_parents'],'all_full_typed_ref_multisets_equal':True,'multiplicity_preserved':True},
     'carrier_reason_encoding':{'count':304,'mapping':'MISSING_CALENDAR_CARRIER <-> SOURCE_NULL_NO_ANNUAL_CARRIER_6_17 ONLY when both annual carrier rows absent','proof':'checkpoint_review/carrier_reason_evidence.json; same SOURCE_NULL rank/ratio and emptyrefs. Frozen rank_pool emits inputref for each existing annual row, so emptyrefs proves both absent; carrier bounds independently6..17.'},
     'remaining_issues':[{'id':'C24-REASON-ENCODING','scope':'independent validator output only','status':'represented by explicit immutable addendum; original default reason remains in run1'},{'id':'C24-REF-LIST-ORDER','scope':'independent validator serialization only','status':'complete multiset equivalence proven; original lists unmodified'}],
     'limits':['namednativevariants, not author/rawdataset equivalence','fixed202012target and17cohorts, not allhistory research framework','actualpublishedPIT unknown; approved assumed nextsession clocks and originalmodel clocks retained','QR/residual floating diagnosticstrings not byteequal across numericalalgorithms; independent mandatory certificates checked','no factor adoption/effect/IC/labels/backtest'],
     'guard_before_hash_decode':True,'original_table_reads':0,'D_payload_opens_each':1,'unresolved_input_rows_isolated':52,'new_external_master_reads':0,'root_acceptance':'PENDING'})
text='''# V24独立真实数学QA最终交接

当前有效结果是final_scope_findings.json及complete_parent_list_proof/result.json，等待中控验收。原run1/result.json保留ISSUES9444，不改旧code、数学、时钟、阈值和任何D文件。

真实运行：native session32575，PID48875，exit0，47.5秒。先真实8角色guard，再356输入各一次bufferSHA+decode，独立构建答案后才读19个生产比较文件。全部5180目标、5历史rank池、12RD cohort及所有状态/时钟/ordinal/quality在冻结口径下核对。最大数值差3e-78，412次高精度输入转换对照最大2.97e-76。

9444表示差异已逐项解释：304双端carrier缺失原因仅在严格条件下映射；9140字段位置差异覆盖2618父列表，其中2313年度列表三个字段唯一，305target聚合按完整typed-ref多重集合逐属性/重复次数相等。原记录未删或改。proof PID49487 exit0，原表/D读取0。

预算分开：原真实运行56,554,771bytes IO；初步C检查点分析后累计78,887,089，仍在原80MiB内。中控随后单独授权64MiB checkpoint-only证明和最终hash，不回改原预算；精确分账见final_resource_ledger.json。主RSS616,316,928，主活动上界249,210,209；proofRSS75,251,712、活动26,710,213。全部数值输出最终有SHA，14proof文件复用同bufferSHA，不重复读取。原master12.7MB未读，复用V22已验收身份/currency_snapshot；52未解析隔离保留。

人工公开复现：项目根执行 `.venv-qlib/bin/python -B 因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_V24独立真实数学复算_v1/test_public.py`。23项编排检查已通过，原始比较程序见run.py、独立数学见reference.py。launch.py和proof脚本均有既存产物拒绝重放保护，不再次打开真实375payload。历史pending清单/IO请求/临时接口问题全部保留，由本最终入口替代pending状态，不覆盖旧字节。

本轮没有外部模型/数据外发，没有因子效果/标签/IC/回测。操作中曾误建上层空placeholder并立即仅删除该新文件，未改变已有研究对象，见operation_correction.json。
'''
q=P/'最终人工审阅入口.md';b=text.encode();q.write_bytes(b);pins[str(q)]={'path':str(q),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'mtime_ns':q.stat().st_mtime_ns,'hash_origin':'VERIFIED_WRITE_BUFFER'}
# Every remaining own artifact is hashed once in this phase. No input or D path.
for q in sorted(P.rglob('*')):
    if not q.is_file() or str(q) in pins:continue
    b=q.read_bytes();read_IO+=len(b)
    hash_reads.append({'path':str(q),'bytes':len(b),'action':'final_integrity_hash_only'})
    pins[str(q)]={'path':str(q),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'mtime_ns':q.stat().st_mtime_ns,'hash_origin':'FINAL_INTEGRITY_SINGLE_READ'}
stageIO=proof['additional_checkpoint_IO']+read_IO
assert stageIO<=64*1024**2
assert time.monotonic()-start+proof['elapsed_seconds']<180
write('final_resource_ledger.json',{'original_real_run':{'IO_bytes':56554771,'cap_bytes':83886080,'PID':48875,'session':32575,'exit':0,'RSS_bytes':616316928,'active_data_bytes':249210209,'elapsed_seconds':execution['elapsed_seconds']},
     'prior_C_analysis':{'IO_bytes':22332318,'original_phase_total':78887089,'cap_bytes':83886080},
     'separate_checkpoint_phase':{'proof_IO_bytes':proof['additional_checkpoint_IO'],'final_integrity_read_IO_bytes':read_IO,'phase_total_IO_bytes':stageIO,'phase_cap_bytes':67108864,'D_reads':0,'original_reads':0,'proof_PID':49487,'proof_exit':0,'proof_RSS_bytes':proof['RSS_bytes'],'proof_active_bytes':proof['active_data_bytes'],'finalizer_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'proof_and_finalizer_seconds':time.monotonic()-start+proof['elapsed_seconds'],'hash_reads':hash_reads,'reused_hashes':len(proof_ledger)},
     'global_related_IO_bytes':78887089+stageIO,'no_claim_global_under80MiB':True})
manifest={'status':'FROZEN_SCOPED_QA_WITH_EXPLICIT_REPRESENTATION_ADDENDUM_WAIT_ROOT','files':list(pins.values()),'root_acceptance':'PENDING','all_own_data_outputs_SHA_bound':True,'D_files_rehashed':False}
b=(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n').encode();(P/'delivery_manifest.json').write_bytes(b)
ready={'status':'READY_FOR_CONTROLLER_FINAL_INDEPENDENT_QA_ACCEPTANCE','manifest':{'path':str(P/'delivery_manifest.json'),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()},'files':len(pins),'original_ISSUES':9444,'complete_parent_proof':True,'remaining_real_math_differences':0,'root_acceptance':'PENDING'}
(P/'FINAL_READY.json').write_text(json.dumps(ready,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'ready':ready,'postrun_phase_IO':stageIO,'global_IO':78887089+stageIO}),flush=True)
