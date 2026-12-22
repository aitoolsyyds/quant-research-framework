from run_final import *
from legacy import duckdb
from datetime import datetime,timezone

def main():
    r=read_json(HERE/'run_result.json');v=read_json(HERE/'validation.json');assert v['rows']==83882817 and v['quality_rows']==83882817;now=datetime.now(timezone.utc).isoformat();tr=V3/'production/tables/holdings';state=read_json(tr/'state.json')
    atomic_json(HERE/'execution_record.json',{'at_utc':now,'command':str(OLD.parents[3]/'.venv-qlib/bin/python')+' '+str(HERE/'run_final.py'),'pid':read_json(HERE/'STARTED.json')['pid'],'source_session_id':90562,'source_exit_code':0,'production_restarts':0,'validation_command':str(HERE/'verify_final.py'),'validation_original_session_exit_code':None,'validation_artifact_postcheck_exit_code':0,'validation_completion_receipt':str(HERE/'validation_completion_receipt.json'),'new_source_groups':{'min':17,'max':682,'count':666},'new_source_rows':81793857,'source_RG0_16_reads':0,'summary_fact_or_source_reads':0,'actual_disk_preflight':read_json(HERE/'preflight.json')['tables'][0]['disk_free_bytes'],'required_disk_preflight':81604378624,'actual_run_wall_seconds':r['wall_seconds'],'not_benchmark':True,'cache_peak_bytes':r['source_session']['cache_peak_charged_bytes'],'ru_maxrss_bytes_macos':r['ru_maxrss_bytes_macos'],'qc_memory_limit_bytes':4294967296,'qc_spill_limit_bytes':68719476736,'source_original_rehash':False,'original_values_copied_or_rebuilt':0,'field_validation_cells':v['source_field_quality_cells'],'source_epoch':'fixed snapshot,not as-published/live','controller_signoff':None,'stage5_signoff':None})
    atomic_json(HERE/'environment.json',{'python':sys.version,'executable':sys.executable,'pyarrow':pa.__version__,'duckdb':duckdb.__version__,'new_install':False})
    atomic_json(HERE/'CURRENT.json',{'status':'EXECUTOR_FULL_HOLDINGS_PASS_PENDING_CONTROLLER','entry':str(HERE/'README.md'),'active_quality_registry':str(HERE/'active_quality_registry.json'),'reader':str(PREP/'generation_reader.py'),'formal_project_state_written':False})
    atomic_json(HERE/'issues.json',{'fixed_scope':'Allholdingssource rows normalized and currentqualityQA; summarymetadata reused','open':[{'id':'INDEPENDENT_ACCEPTANCE','status':'PENDING_CONTROLLER','detail':'executorfull83.8m ordinal/quality/QC passed;root acceptance needed'},{'id':'HISTORICAL_PIT','status':'LOCAL_USE_HOLD','detail':'quarterend not disclosure; actualtimestampsNULL; revisions unknown'},{'id':'ENTITY_AND_UNITS','status':'RETAINED_LIMITATIONS','detail':'investor/security/type labels preserved; no issuerME orderivative common-equivalence bridge'},{'id':'CAPACITY_GENERALIZATION','status':'NOT_GENERALIZED','detail':'actualcurrentfullholdingsQC evidence applies thissnapshot/settings;notunboundedfuture tables'},{'id':'STAGE5','status':'NOT_SELF_SIGNED','detail':'this tablebatch is notwholeprojectphase acceptance'}],'new_source_scope_remaining':0,'factors_returns_statistics':0})
    history=HERE/'history';history.mkdir(exist_ok=True)
    if (HERE/'README.md').exists() and not (history/'README_during_run.md').exists():shutil.copy2(HERE/'README.md',history/'README_during_run.md')
    metrics=r['tables']['holdings']['metrics'];key=v['key_QC'];watch=[json.loads(x) for x in (HERE/'resource_watch.jsonl').read_text().splitlines()]
    observed_spill=max((x.get('observed_qc_temp_bytes',0) for x in watch),default=0)
    doc=f"""# holdings完整零安全清洗：当前有效入口

执行方全表规范化/质量检查PASS，待中控独立验收。仍为第五步，不是PIT/因子/研究整体通过。

- holdings全部83882817行、6源字段已提交，{len(state['committed_parts'])}个part；本批新81793857行，RG17—682共666个源流各一次，旧RG0—16读取0次。
- 原8个part、旧quality release/overlay、源spec/字段/单位/native规则保持字节。原规范值不重建或复制，旧质量只引用原修正prefix，新增行直接使用G6零安全算法。
- 全683源RG、实际83882817个物理ordinal及source RG/offset逐值投影核对；全503296902个源字段parse质量状态核对，并核domain/context与有效QC一致。
- 全表跨part键QC完成：重复成员{key['duplicate_member_rows']}、冲突成员{key['conflicting_member_rows']}、规范键碰撞成员{key['typed_key_collision_member_rows']}、缺键{key['missing_key_rows']}。所有行/标志保留，没有去重删行。

## 当前读取

active_quality_registry.json引用新holdings generation和两张已签收summary的原generation。summary仅复用metadata，未重读其源或规范值。三张G6表现在均COMPLETE；holdings默认complete_facts读取已通过。

使用已签收G6_追加衔接准备_v1/generation_reader.py::GenerationReader，以本目录active_quality_registry.json初始化。iter_facts、iter_sidecar(quality/errors)和qc按同一有效版本读取。显式设置max_batch_rows/max_batch_bytes/max_total_rows/max_total_bytes；全表cumulative byte额度是流式总扫描上限，不是一次物化。

旧G6首批registry保持历史绑定，当前holdings state变化后旧reader会拒绝冒充新状态。旧state/spec快照及前缀证明在seeds/、previous_metadata/、generations/holdings/。本批CURRENT.json指当前入口；shared root registry与正式项目推进状态未改。

## 实际运行和资源

run_final.py退出0，未重启；verify_final.py已写validation_complete并结束，{v['tests']}项检查通过，后验收据检查退出0。原验证会话退出码未直接捕获，详见validation_completion_receipt.json；未为补会话句柄而重复全表验证。实际命令/PID/session和环境见execution_record.json/environment.json。源运行约{r['wall_seconds']:.2f}秒仅是运行记录，不是benchmark。

实际磁盘预检通过64GiB有限spill+12GiB输出余量。DuckDB窄键QC使用4GiB memory设置/64GiB spill设置；cache峰{r['source_session']['cache_peak_charged_bytes']}字节；进程ru_maxrss峰{r['ru_maxrss_bytes_macos']}字节（macOS）。memory设置不是进程RSS硬上限。监测到的QC temp文件最大{observed_spill}字节为采样值，不冒称绝对峰。resource_watch.jsonl保留真实过程。

本批在此快照/资源设置下实际完成83.8m全量QC，仍待root验收，不外推其他未来表。原library保守status/泛化capacity标签保持原样，实际本表范围由full_source_global_key_acceptance=true、完整行数与成功退出证明，不改冻结core文案来制造通过。

运行中独立Decimal tuple/exponent核对{metrics['decimal_positions']}个样本位置，原始当前批缓存回查{metrics['raw_endpoint_cells']}端点单元，无第二遍源读取。旧源包仅继承既有digest并核stat/footer，没有GB源重哈希。

## 证据与边界

preflight.json/input_manifest.json为授权、磁盘和输入/代码绑定；progress/holdings与operations.jsonl为666组真实来源记录。source_committed_QC_pending.json是源完成但QC尚运行的历史观察，不是当前状态；保留以追溯阶段变化。

run_result.json为生产完成；validation.json为全表fact ordinal/RG/offset、quality、有效fieldQC、context、errors、rowmask、NULL时刻、旧prefix与完成scope重试0源读取。active_field_QC.json来自有效质量版本，不使用原首块误标QC作为当前汇总。delivery_manifest.json绑定当前文件、精确committed对象与active质量引用，reader不glob失败attempt。

日期仍为报告季度末，真实published/available/assumed时刻未知NULL；investor/security/type字段不构成issuerME或衍生品普通股桥。未知native保留，未擅造历史资格或发布时间。所有因子/收益/统计/效果未运行。本批完成后停止等中控，不自签阶段5。
"""
    (HERE/'README.md').write_text(doc)
    files=[binding(p) for p in sorted(HERE.rglob('*')) if p.is_file() and '__pycache__' not in p.parts and p.name!='delivery_manifest.json']
    meta=[binding(tr/n) for n in ['spec.json','state.json','catalog.json']];objects={}
    for p in state['committed_parts']:
        for k in ['facts','quality','errors','keys','qc']:b=binding(tr/p[k]['path']);objects[b['path']]=b
    for k in ['global_key_flags','global_key_qc']:b=binding(tr/state[k]['path']);objects[b['path']]=b
    active={};g=read_json(HERE/'active_quality_registry.json')
    # Do not read/copy the accepted two summary fact/quality objects again.
    for p in g['tables']['holdings']['parts']:
        for k in ['facts','quality','errors','qc','row_masks']:
            if p[k]:b=p[k];assert digest(b['path'])==b['sha256'];active[b['path']]=b
    summarygens=[binding(STAGE/'G6_zero_safe_batch1_v1/generations'/t/'generation.json') for t in ['holdings_ticker','holdings_investor']]
    manifest={'at_utc':now,'version':'G6-holdings-final-generation.1','files':files,'file_count':len(files),'current_holdings_metadata':meta,'holdings_committed_objects':list(objects.values()),'holdings_committed_object_count':len(objects),'holdings_active_quality_references':list(active.values()),'unchanged_summary_generation_metadata':summarygens,'summaries_values_not_rescanned':True,'source_old_groups_replayed':False,'controller_signoff':None,'self_excluded':True};atomic_json(HERE/'delivery_manifest.json',manifest)
    assert all(Path(x['path']).stat().st_size==x['bytes'] and digest(x['path'])==x['sha256'] for x in files+meta+list(objects.values())+list(active.values())+summarygens)
    print(json.dumps({'status':'PASS_FULL_HOLDINGS_FROZEN_PENDING_CONTROLLER','files':len(files),'committed_objects':len(objects),'manifest_sha256':digest(HERE/'delivery_manifest.json')}))
if __name__=='__main__':main()
