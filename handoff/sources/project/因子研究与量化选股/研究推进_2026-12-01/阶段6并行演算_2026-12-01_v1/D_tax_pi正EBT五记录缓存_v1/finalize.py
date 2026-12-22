import bisect,calendar,csv,hashlib,json,subprocess,sys
from datetime import date,datetime,timezone
from pathlib import Path
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;BASE=P.parent;BOARD=BASE.parents[1]
if(P/'READY.json').exists():raise FileExistsError('frozen')
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(f):
 f=Path(f);b=f.read_bytes();return {'path':str(f),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
receipt=read('read_receipt.json');recovery=read('recovery_evidence.json');execution=read('execution.json');assert execution['exit']==1 and recovery['projected_source_additional_bytes']==0 and recovery['cache_values_changed']==False;rows=pq.read_table(P/'selected_facts.parquet').to_pylist();quality=pq.read_table(P/'selected_quality.parquet').to_pylist();refs={r['parquet_physical_ordinal']:r for r in read('source_refs.json')};packet=read('native_packet.json');assert len(rows)==len(quality)==5 and len(packet['results'])==5;assert all(r['status']=='READY_NATIVE_HISTORY'for r in packet['results']);assert len(read('field_quality_pairs.json'))==35;assert receipt['enum_VALID']==35
cal=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=cal.session_date.astype(str).tolist();closes=pd.to_datetime(cal['close'],utc=True).tolist();readable=[]
for r in rows:
 ref=refs[r['parquet_physical_ordinal']];end=r['reportperiod'];m=end.year*12+end.month-1+4;y,mo=divmod(m,12);anchor=date(y,mo+1,calendar.monthrange(y,mo+1)[1]);model=closes[bisect.bisect_right(days,str(anchor))].isoformat();native=ref['assumed_available_at'];combined=max(datetime.fromisoformat(native),datetime.fromisoformat(model));assert combined<=datetime.fromisoformat('2020-02-03T21:00:00+00:00')
 readable.append({'security_id':'SHARADAR:199059','ticker':r['ticker'],'dimension':r['dimension'],'reportperiod':str(r['reportperiod']),'fiscalperiod':r['fiscalperiod'],'source_filing_date':str(r['date']),'source_public_date_day':str(r['public_date']),'actual_published_at':None,'actual_available_at':None,'native_assumed_next_session_close':native,'author_model_report_plus4month_end_anchor':str(anchor),'author_model_assumed_next_session_close':model,'combined_input_assumed_available_at':combined.isoformat(),'ebt':str(r['ebt']),'taxexp':str(r['taxexp']),'parquet_physical_ordinal':r['parquet_physical_ordinal'],'source_row_group':r['source_row_group'],'source_row_offset':r['source_row_offset'],'native_key_state':r['native_key_state'],'revision_state':r['revision_state'],'history_use_restriction':r['history_use_restriction'],'field_enum_domain':'ALL7FIELDS_ENUM0_DOMAIN0','actual_historical_currency':'NOT_ROW_CERTIFIED;USDsnapshotonly'})
q=sorted((r for r in rows if r['dimension']=='ARQ'),key=lambda x:x['reportperiod']);indices=[4*int(r['fiscalperiod'][:4])+int(r['fiscalperiod'][-1])for r in q];assert len(q)==4 and indices==list(range(indices[0],indices[0]+4));write('readable_facts.json',readable)
with(P/'readable_facts.csv').open('w',newline='')as f:
 w=csv.DictWriter(f,fieldnames=list(readable[0]));w.writeheader();w.writerows(readable)
write('clock_semantics.json',{'status':'CLARIFIED_TYPED_DAY_VS_ACTUAL_TIMESTAMP_VS_ASSUMED_MODEL','public_date':'ARsourcefilingDAY copiedfromdate; notpreciseintradaytimestamp','published_at':None,'available_at':None,'native_assumption':'strictnextXNASsessioncloseafterfilingdate','author_model_assumption':'endofreportmonth+4 ->strictnextXNASsessionclose, perapprovednativeJKPproject; nooriginalfullprepclockequivalenceclaim','combined_clock':'maxofbothinputassumptions; separatelyreported, notactualverifiedpublictime','fiscal_indices':indices,'four_fiscal_quarters_contiguous':True,'factor_value_computations':0})
process=[]
for pid in [execution['PID'],recovery['PID']]:
 p=subprocess.run(['ps','-p',str(pid),'-o','pid=,command='],capture_output=True,text=True);assert p.returncode==1 and not p.stdout.strip();process.append({'PID':pid,'ps_exit':p.returncode,'stdout':p.stdout})
write('process_readback.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'no_owned_active_processes':True,'checks':process});write('recovery_execution.json',{'command':['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B',str(P/'recover_local.py')],'actual_PID':recovery['PID'],'actual_exit':0,'verification':'foregroundexec returnedexit0andprintedPID26952; recovery_evidence.json independentlysavedPID','exact_spawn_timestamp_not_captured':True,'postdecode_only':True,'source_projection_replay':False})
write('delivery_readback.json',{'status':'PASS_LOCAL_FIXED5_INPUT_WAIT_ROOT_ACCEPTANCE','rows':5,'numeric_fields':2,'exact_Decimal_type':'decimal256(76,18)','field_quality_pairs':35,'VALID_enum':35,'domain_nonzero':0,'native_facts':10,'native_request_statuses':['READY_NATIVE_HISTORY']*5,'oldrawsample_10numeric_cells_exact':True,'exact_native_class':199059,'AR_dimensions':['ARY','ARQ'],'ART_MR_rows':0,'actual_IO_bytes':39050276,'IO_cap':67108864,'physical_rows_eachkind':637504,'RGs_eachkind':104,'original_projection_PID':execution['PID'],'original_projection_exit':1,'original_projection_exit_reason':'ownwrongNULLassertonfilingdaypublic_date; persistedcachecompleteandunchanged','local_only_recovery_PID':recovery['PID'],'local_only_recovery_exit':0,'local_recovery_projected_source_bytes':0,'projection_peak_RSS':316129280,'recovery_peak_RSS':recovery['local_process_RSS_bytes'],'largest_owned_process_peak_RSS':max(316129280,recovery['local_process_RSS_bytes']),'Arrow_threads':2,'formula_values_computed':0,'input_formal_acceptance':'PENDING_ROOT','no_owned_active_processes':True})
write('input_manifest.json',{'authorization':receipt['authorization'],'approved_plan':receipt['plan'],'state':receipt['state'],'spec':receipt['spec'],'source_types_units':pin(P/'field_contracts.json'),'guard':pin(P/'actual_guard_evidence.json'),'typed_code_semantics':{'kernel':recovery['kernel'],'writer':recovery['writer']},'raw_original_table_reads':0,'large_source_hash_passes':0,'sidecar_rawerrors_not_read':'perfieldenum/domain+boundsidecarrefs, noinventederrorreason','normalization_native_core':pin(BASE/'D_财报真实适配_v2/real_run_v1/native_cache.py')})
(P/'README.md').write_text('''# tax_pi 五记录输入缓存 v1

当前：本地输入核验完成，等待根正式输入验收；没有计算tax_pi值。

按批准计划208投影一次读取76个白名单facts/quality文件，各104RG/637504物理行；实际39050276bytes，64MiB预算内，RSS316129280bytes，2线程。选择AAPL原生199059，1ARY+4ARQ共5行；ebt/taxexp保持Decimal256(76,18)，35字段质量槽位全部enum0/domain0；native核5请求10事实全部READY，源定位和财政4季连续已核。两字段10个值与原冻结样本精确Decimal相同。可读值/clock在readable_facts.json/csv，来源路径/acceptedSHA/ordinal/原RGoffset与sidecars在source_refs.json。

原投影worker26617实际exit1，失败在全部投影和5+5parquet已落盘后的错误断言public_date应NULL；run.log/execution/failure与原worker完整保留。冻结清洗核明确public_date=AR原始date（日粒度），MR为NULL。修复的是本任务解释，未删值/改NULL，也未把它当真实盘中发布时刻。

recover_local.py进程26952仅从已保存5行及metadata完成后置校验，实际exit0；新增源投影读取0、无208重跑。原fact/quality缓存字节保留。typedRG定位按接受state连续ordinal范围、冻结writer8192行RG合同与批准footer恢复，原sourceRG/offset均与缓存实列逐项匹配，没有猜来源行。

真实timestamp published_at/available_at仍NULL。另列源申报日、native次XNAS会话close假设、作者report+4月月末后下一会话close模型；combinedmax未晚于2020-02-03T21:00Z。public_date不是这些timestamp的替代。历史实际币种/FX未按行证明，USD只为metadata快照；issuer量附属于directnativeclass，不作每股或类股ME换算。

额外错误/NULL不会被筛掉或填0；本批实际5行均valid，row_issue_mask不在批准投影故未读未造。所有错误侧表原路径/hash指针保留，没有声称已读errorsbody或全112字段有效。

READY只表示执行方待验交付，不是root输入接受；root接受前不运行tax_pi算例，不做标签/score/returns/IC/backtest。
''')
files=[pin(f)for f in sorted(P.iterdir())if f.is_file()and f.name not in('delivery_manifest.json','READY.json')];write('delivery_manifest.json',{'status':'FROZEN_FIXED5_INPUT_RECOVERED_LOCAL_ONLY_WAIT_ROOT','files':files});write('READY.json',{'status':'READY_FIXED5_TYPED_INPUT_WAIT_ROOT_ACCEPTANCE','manifest':pin(P/'delivery_manifest.json'),'readback':pin(P/'delivery_readback.json'),'factor_values_computed':0,'projection_original_exit':1,'local_recovery_exit':0})
for f in files:assert pin(f['path'])==f
print(json.dumps({'status':'READY_INPUT_ONLY','files':len(files),'manifest':pin(P/'delivery_manifest.json')},ensure_ascii=False))
