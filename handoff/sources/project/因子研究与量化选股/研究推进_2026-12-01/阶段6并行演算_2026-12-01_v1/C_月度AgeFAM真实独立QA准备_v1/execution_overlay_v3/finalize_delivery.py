"""Finalize own evidence with write-buffer hashes; never reopen market inputs."""
from pathlib import Path
import hashlib,json,resource,time
P=Path(__file__).resolve().parent;V4=P/'post_failure_resume_v4';SUP=V4/'supplement_addendum_v1'
if(P/'FINAL_READY.json').exists():raise FileExistsError('frozen delivery no replay')
control=72658870;data=91565004;read_events=[];pins={};start=time.monotonic()


def load(q,category='data'):
    global control,data
    b=q.read_bytes()
    if category=='data':data+=len(b)
    else:control+=len(b)
    assert data<=100663296 and control<=100663296 and data+control<=201326592
    read_events.append({'path':str(q),'bytes':len(b),'category':category})
    pins[str(q)]={'path':str(q),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'mtime_ns':q.stat().st_mtime_ns,'hash_basis':'FINAL_SAME_READ_BUFFER'}
    return json.loads(b)


def write(n,obj):
    q=P/n;b=(json.dumps(obj,ensure_ascii=False,indent=2)+'\n').encode();q.write_bytes(b)
    pins[str(q)]={'path':str(q),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'mtime_ns':q.stat().st_mtime_ns,'hash_basis':'FINAL_WRITE_BUFFER'}


inspections=load(V4/'postrun_inspection_reads.json','control');data+=inspections['bytes']
probe=load(SUP/'schema_probe.json','control');data+=probe['actual_C_checkpoint_read']['bytes'];control+=probe['control_resume_plan_read_bytes']
binding=load(SUP/'binding.json','control');control+=binding['this_binding_prep_control_plan_bytes']
supp=load(SUP/'result.json');data+=supp['data_checkpoint_bytes'];control+=supp['control_binding_read_bytes']
# Proof read-buffer hashes bind both the exact standalone supplementary copy and
# the existing independent FAM answer without another7.3MB reread.
for x in supp['data_checkpoint_reads']:
    q=Path(x['path']);assert q.stat().st_size==x['bytes']
    pins[str(q)]={'path':str(q),'bytes':x['bytes'],'sha256':x['sha256'],'mtime_ns':q.stat().st_mtime_ns,'hash_basis':'REUSED_VERIFIED_SUPPLEMENT_PROOF_BUFFER_SHA'}
main_hashes=load(P/'run1/write_buffer_hashes.json')
resume_hashes=load(V4/'run1/write_buffer_hashes.json')
for x in main_hashes+resume_hashes:
    q=Path(x['path']);assert q.is_relative_to(P)and q.stat().st_size==x['bytes']
    if str(q)not in pins:pins[str(q)]={**{k:x[k]for k in ('path','bytes','sha256')},'mtime_ns':q.stat().st_mtime_ns,'hash_basis':'REUSED_RUNTIME_WRITE_BUFFER_SHA'}
result=load(V4/'run1/result.json')
failure=load(P/'run1/failure.json')
guard=load(P/'run1/actual_guard.json','control')
main_execution=load(P/'execution.json','control');resume_execution=load(V4/'execution.json','control')
assert result['differences']==0 and supp['records']==93 and supp['exact_keys_status_months_and_typed_locators']
write('final_findings.json',{'status':'PASS_SCOPED_NUMERIC_AND_HISTORY_QA_WITH_RESOURCE_TELEMETRY_LIMIT_WAIT_ROOT',
      'Age_rows':2590,'Age_finite':1904,'Age_native_leftboundary_excluded':686,'separate_diagnostics':3,
      'FAM_rows':2590,'FAM_finite':273,'FAM_missing_dependencies':93,'FAM_excluded_age':269,'FAM_excluded_nominal':506,'FAM_other_quintile_or_no_bin':1449,
      'full_prefilter_reference':1815,'sourceprofile_edges':result['rank_reference']['scalar_edges'],'full_reference_before_finite_filter':True,
      'monthly_census':{'rows':1723735,'classes':16969,'observedcount_origin_censor_clock_checked':True},
      'shared_history':{'rows':213789,'fields':17,'full_typed_canonical_row_hash_order_and_counts_match':True,'noBetaMath':True,'source_locator_fields':'v16_bucket+v16_file_ordinal plusoriginalendpoint/typedordinaldistinct'},
      'comparisons':result['comparisons'],'maximum_FAM_value_difference':result['maximum_value_difference'],'Age_exact_integer_values':True,'all_status_NULL_clock_source_refs_exact':True,
      'supplement93':{'fully_compared':True,'prefilter_dependencies':465,'return_state_records':558,'prior_structureonly_limit_closed_by':str(SUP/'result.json')},
      'first_failure':{'PID':56544,'session':24737,'exit':1,'reason':'comparison diagnosticpath str+integer metadata key; source/ownmathcompleted; originalcode/failureunchanged'},
      'recovery':{'PID':57168,'session':87263,'exit':0,'schema_or_diagnostic_fix_only':True,'mathematics_rerun':False,'oldCmonthly_or_originalDhistory_reopens':0,'source_scope_not_shrunk':True},
      'actual_guard':'originaltime/ret roles passed beforebody; explicitnative nominal/count authority used; prcUNKNOWN_ROLE retained, no rename/registryedits',
      'resource_evidence_limit':'firstprocess exceptiondidnotpersist terminal ru_maxrss/activepeak. RSS checkpoints316112896and source/postmathcapassertionspassed; terminalpeak notclaimed. Continuationfullpeak213647360/active56529989; supplementRSS52232192. No rerun torepairtelemetry.',
      'scope_limits':['nativevendororigin exclusion not sourceelapsedCRSPcount equality','fixedsnapshot observedpriceindex not completewealth/strictpublicationPIT','one202012fullhistoricaldecisionpool, not allhistoryperformance or factoradoption','no Beta/daily/IC/labels/effects'],
      'root_acceptance':'PENDING'})
text='''# Age/FAM完整目标池独立QA最终交付

当前有效结论：数值、完整池、来源/时钟及共享历史QA通过，等待中控签收；首进程异常终态资源峰值缺失另列，不假装完整工程遥测通过。当前唯一交接为final_findings.json与本清单；原准备13文件和原CODE_READY均保持冻结。

独立答案来自64个旧C月度verifiedbuffer，一遍完整1723735月行/16969类股重建观察计数、起点、native左边界和假定nextsession时钟。2590Age=1904有限+686native左边界NULL，另3诊断有限。全2590目标端点预筛1815进入qcut5，先分位后最终动量；FAM273有限、93缺依赖、269年龄排除、506名义价格排除、1449其它分位/无bin，完整键不删。

数值/NULL/status/clock/来源定位全匹配：310536精确比较与4360数值比较，FAM最大差4.440892098500626e-16，保持原1e-12+1e-10abs容差；Age整数精确。真实publication/availability仍NULL，输入假定时钟与modelclock分开。旧prcUNKNOWN_ROLE完整保留，仅采用真实存在time/ret旧角色与已采用native nominal/count增量。

213789行D最后120观察月共享cache：完整17字段按类型标签/float位/NULL/date/UTCtime/locator进行单行SHA与证券、bucket有序SHA，行数/键序/次数一致。每证券只保留120单行摘要，未计算Beta。另93补充缺失记录已从C自己的独立FAM答案逐项复核，465lag+558return-state全部一致，补充文件此前structure-only边界已由不可变addendum关闭。

运行历史：主session24737/PID56544，22.126秒后exit1，原因仅诊断路径拼接整数键TypeError。独立数学已完成、输入64C与64D历史各首次读取已落盘；不改旧代码或失败。新比较器7人工回归通过，session87263/PID57168比较续作exit0，用时2.826秒，复用C答案/C缓存，不重算、不重读A源或已读C/D原历史。7个D比较文件在续作首次读取。数学/时钟/阈值/样本完全不变。

资源与IO详细分账见final_resource_ledger.json。每类96MiB、合计192MiB读取上限均检查；输出64MiB。控制面是本项目Python逻辑读取，不冒称OS物理磁盘指标，native/importloader/安装库内部传输不在该口径。第一进程只留存RSS检查点316112896及capassertions，异常终态峰值未持久化；后续完整进程RSS213647360/活动56529989，补充RSS52232192。该遥测缺口保留，不重跑数据掩盖。

复现：原launch入口已存在execution/run目录，拒绝重放；真实输入不再次运行。可独立运行新比较器test_comparison.py（7个纯人工回归），或原21overlayfixtures，均不读付费源。22旧准备检查由根已重放，本批未重复。所有真实run.log、PID/exit、故障、读账和writebufferSHA保留。没有实盘、外发数据、模型、Beta数学、IC、标签或效果。
'''
q=P/'最终人工审阅入口.md';b=text.encode();q.write_bytes(b);pins[str(q)]={'path':str(q),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'mtime_ns':q.stat().st_mtime_ns,'hash_basis':'FINAL_WRITE_BUFFER'}
# All numerical outputs already have verified write/read-buffer hashes. Read only
# remaining small own code/control/ledger artifacts, no marketinput rehash.
for q in sorted(P.rglob('*')):
    if not q.is_file()or str(q)in pins:continue
    if q.suffix=='.bin':raise AssertionError('missing verified consumed copy hash: '+str(q))
    b=q.read_bytes();category='data'if '/run1/'in str(q)or q.name=='verified_supplement.json'else'control'
    if category=='data':data+=len(b)
    else:control+=len(b)
    read_events.append({'path':str(q),'bytes':len(b),'category':category})
    pins[str(q)]={'path':str(q),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'mtime_ns':q.stat().st_mtime_ns,'hash_basis':'FINAL_SINGLE_SMALL_ARTIFACT_READ'}
assert data<=100663296 and control<=100663296 and data+control<=201326592
assert sum(q.stat().st_size for q in P.rglob('*')if q.is_file())<=67108864
write('final_resource_ledger.json',{'formal_main':{'PID':56544,'session':24737,'exit':1,'data_bytes':65051227,'control_bytes':72341214,'native_elapsed_seconds':22.12630091700703,'RSS_checkpoints_bytes':316112896,'terminal_RSS_peak':'NOT_PERSISTED_AT_EXCEPTION','cap_checks':'passedatguard,sourcebuckets,postmath; crashduringhistorycompare'},
     'comparison_continuation':{'PID':57168,'session':87263,'exit':0,'cumulative_data_at_exit':91565004,'cumulative_control_at_exit':72658870,'native_elapsed_seconds':2.8262423340056557,'RSS_peak_bytes':213647360,'active_bound_bytes':56529989,'old_source_reopens':0},
     'supplement_and_finalization':{'probe_data_bytes':224069,'supplement_proof_data_bytes':7519992,'supplement_RSS_peak_bytes':52232192,'finalizer_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'additional_read_events':read_events},
     'final_cumulative':{'data_payload_support_checkpoint_reads':data,'control_code_metadata_reads':control,'combined_reads':data+control,'each_category_cap':100663296,'combined_cap':201326592,'native_source_payload_files_original_open_once':137,'source_A_monthly_daily_original_reopens':0,'output_bytes_before_finalmanifest':sum(x['bytes']for x in pins.values())},
     'earlier_preparation':'separatedevelopmentmetadata/publicfixtures, notretroactivelyclaimedmetered; owncheckpointinspectionsafterfailure includedincontinuationbalance; Doldphase87.6MB neverusedasCmeasurement',
     'read_measurement':'Pythonlogicalapplicationtransfers, installed/native/importloaderinternalsnotOSdisktelemetry','resources_not_silently_upgraded':True})
manifest={'status':'FROZEN_SCOPED_AGE_FAM_HISTORY_QA_TELEMETRY_LIMIT_DISCLOSED','files':list(pins.values()),'root_acceptance':'PENDING','data_source_rehashes_for_finalization':0,'unmodified_original_failure':True}
b=(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n').encode();(P/'delivery_manifest.json').write_bytes(b)
r={'status':'READY_FOR_CONTROLLER_COMPLETE_NUMERIC_AND_HISTORY_QA_REVIEW','manifest':{'path':str(P/'delivery_manifest.json'),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()},'files':len(pins),'differences':0,'supplement93_complete':True,'terminal_firstprocess_RSS_telemetry_missing':True,'root_acceptance':'PENDING'}
(P/'FINAL_READY.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'ready':r,'final_data_reads':data,'final_control_reads':control,'combined':data+control}),flush=True)
