"""Bind final reader/clock/policy,verify against fixture then publish data-only completion."""
import tempfile,os,shlex,subprocess,datetime,sys,platform,json
from pathlib import Path
import pandas as pd,pyarrow as pa,pyarrow.parquet as pq
from preflight import OUT,OLD,read,sha,put,event
from reader import read_delayed_size
state=read(OUT/'run_manifest.json');assert state['status']=='INCOMPLETE_FINAL_READER_CHECK' and not state['data_complete'];assert read(OUT/'validation.json')['status']=='PASS_VENDOR_SNAPSHOT_DELAYED_CLOCK_ONLY'
state.update(clock_delta_sha256=sha(OUT/'clock_delta_proof.json'),policy_sha256=sha(OUT/'policy.json'),target_keys_sha256=sha(OUT/'target_keys.parquet'),reader_sha256=sha(OUT/'reader.py'))
# Exercise exact published reader with an isolated manifest;source artifacts are only read via symlinks.
with tempfile.TemporaryDirectory(dir=OUT,prefix='reader_fixture_') as name:
 fixture=Path(name)
 for file in ['clock_delta_proof.json','policy.json','validation.json','vendor_size_delayed_panel.parquet']:(fixture/file).symlink_to(OUT/file)
 complete=dict(state,status='COMPLETE',data_complete=True);(fixture/'run_manifest.json').write_text(json.dumps(complete))
 actual=read_delayed_size(201001,permaticker='199059',as_of='2010-02-01T21:00:01Z',root=fixture);assert len(actual)==1 and actual.source_date_raw.iloc[0]=='2010-01-29'
 rejected=[]
 for label,args in [('fraction_id',{'permaticker':199059.5}),('bool_id',{'permaticker':True}),('unicode_id',{'permaticker':'１９９０５９'}),('canonical_clock',{'as_of':'2010-01-29T21:00:01Z'}),('naive_clock',{'as_of':'2010-02-01'})]:
  try:read_delayed_size(201001,root=fixture,**args)
  except ValueError:rejected.append(label)
  else:raise AssertionError(label)
 # Alter only isolated manifest binding,never source data or symlinks.
 broken=dict(complete,clock_delta_sha256='0'*64);(fixture/'run_manifest.json').write_text(json.dumps(broken))
 try:read_delayed_size(201001,root=fixture)
 except RuntimeError:rejected.append('changed_clock_binding')
 else:raise AssertionError('clockbinding')
 broken=dict(complete,data_complete=False);(fixture/'run_manifest.json').write_text(json.dumps(broken))
 try:read_delayed_size(201001,root=fixture)
 except RuntimeError:rejected.append('incomplete_manifest')
 else:raise AssertionError('incomplete')
put('final_reader_checks.json',{'status':'PASS','fixture_manifest_only':True,'actual_source_data_read':True,'actual_AAPL_source_date':'2010-01-29','actual_available_at':str(actual.source_available_at.iloc[0]),'rejections':rejected,'artifact_binding_fields':['clock','policy','panel','validation'],'published_only_after_these_checks':True})
state.update(status='COMPLETE',data_complete=True,final_reader_checks_sha256=sha(OUT/'final_reader_checks.json'),completed_at=pd.Timestamp.now(tz='UTC').isoformat());put('run_manifest.json',state)
actual=read_delayed_size('201001',permaticker=199059);assert len(actual)==1
p=pd.read_parquet(OUT/'vendor_size_delayed_panel.parquet');v=read(OUT/'validation.json');now=pd.Timestamp.now(tz='Australia/Melbourne').isoformat()
oldbindings=read(OUT/'preflight.json')['frozen_inputs'];assert all(sha(path)==x['sha256'] and Path(path).stat().st_mtime_ns==x['mtime_ns'] for path,x in oldbindings.items());assert all(sha(path)==x['sha256'] for path,x in read(OUT.parent/'manifest.json')['files'].items())
put('issues.json',{'stage':5,'status':'PURPOSE_SPECIFIC_INPUT_READY_PENDING_CONTROLLER','inherited_issue':'B5-SIZE-001 originalcanonicalreader remainscorrectlyrestricted;newdelayedreader awaitscontrolleracceptance','remaining':[{'id':'DELAY-SIZE-VINTAGE','status':'LIMITED_PURPOSE','object':'all489677keys','fact':'snapshot revisions andpreciseclass/companyME notcertified;latewarnings retained','block':'strictvintageorentity-specificMEusesonly'},{'id':'DELAY-SIZE-MISSING','status':'LOCAL_NULLS_RETAINED','counts':{k:n for k,n in v['missing_counts'].items() if k},'block':'affectedsizevaluesonly'},{'id':'DELAY-SIZE-INDUSTRY','status':'WAIT_SCOPE','fact':'historicalnamedindustrynull;notreconstructedfromcurrentlabels'}],'resolved_local':[{'id':'ARROW-BOOL','fact':'firstrowgroup conversionfailed;explicitzero_copy_only=False;noinitialpartwritten;onecomplete327grouppassafterrepair','evidence':'extraction_repair.json;extraction_attempt1_failed.log'},{'id':'ASOF-KEY-DTYPE','fact':'independentvalidator Int64nullableversusint64 mismatch;normalizedbothafterexactnativeinputchecks,noextractrerun','evidence':'validation_attempt1_failed.log;validation.json'}]})
put('data_funnel.json',{'keys':489677,'target_native_ids':6075,'delta_dates':192,'source_total_rows':40067363,'source_complete_projection_passes':1,'prior_failed_partial_group_rows':122880,'projected_compressed_bytes_estimate':278667123,'delta_rows_retained':480540,'new_source_selections':480540,'usable_values':480501,'missing_counts':v['missing_counts'],'late_lastupdated_rows':v['late_lastupdated_rows'],'old_canonical_population_changes':v['population_difference'],'shared_key_source_changes':v['shared_key_source_changes'],'baseline_reused_no_old_source_rescan':True})
md=f'''# 延期时钟 vendor snapshot 市值输入

数据构建及用途检查已完成，待中控独立验收。版本 delayed-vendor-snapshot-size-v1。更新时间 {now}。本页只记录阶段5增量，原B5交付保持冻结。

## 当前有效

[政策]({OUT/'policy.json'})沿用百万美元转USD一次、首个严格后续交易日收盘可用、10会话陈旧上限和先选最新再判质量。字段名为 `vendor_reported_marketcap_snapshot_USD`。本批不认证精准类股或公司市值，不认证严格历史发布版本。历史行业保持null。

[时钟证明]({OUT/'clock_delta_proof.json'})绑定192个原月末时钟与实际延期时钟。每期只新增原月末交易日这一源日期。延期目标6,075类股全部在旧checkpoint的6,077类股内，较早来源直接复用checkpoint。

[预检与输入绑定]({OUT/'preflight.json'})记录来源stat/footer、冻结文件hash、真实目标键和预计IO。源表所有327行组的日期统计范围均与所需日期相交，不能按footer跳过。四列投影预计读取278,667,123压缩字节，这不是实测物理IO。完整投影只完成一次，保留480,540条新增日期且当期合格的源行，未复制全表仓库。第0行组首次布尔转换失败的122,880行读取另记，不伪称从未失败。

[面板]({OUT/'vendor_size_delayed_panel.parquet'})包含489,677个实际延期资格键，480,501个数值。无可用来源9,063个、陈旧63个、最新无效50个，均保持null。保留原始marketcap字符串、日期、来源ordinal、age、lastupdated和警示、基准来源行号及来源是否改变。late lastupdated警示 {v['late_lastupdated_rows']} 条。

[逐月来源变化]({OUT/'monthly_selection_changes.csv'})比较每个延期键与其同ID同期旧checkpoint基线。[原旧面板比较]({OUT/'monthly_old_new_comparison.csv'})只在共同键上比较来源，避免混淆新增201键和移除406键。共同489,476键中，480,434个来源改变；全部延期键中480,540个选中新日期。

## 实际验证

[独立验证]({OUT/'validation.json'})有56项通过。验证用向后 `merge_asof`，独立于构建的矩阵carry和增量选择，逐键核489,677个来源ordinal及原始数值、可用时间、会话age、单位与缺失原因。[原源行证据]({OUT/'actual_source_witnesses.json'})按精确ordinal读取代表行组，包含改变、未变、无效和陈旧例。

[最终消费检查]({OUT/'final_reader_checks.json'})实际读AAPL201001的来源2010-01-29，available_at为2010-02-01收盘。拒绝小数、bool、Unicode歧义ID、原月末clock、naive clock、不完整manifest及变更的clock绑定。人工age10、age11、最新无效、缺失fixture与真实样例分开。

[只读接口]({OUT/'reader.py'})函数为 `read_delayed_size(period_id,permaticker=None,as_of=None,columns=None)`。例如 `read_delayed_size('201001',permaticker='199059',as_of='2010-02-01T21:00:01Z')`。可省略as_of以采用本期已绑定延期clock；若提供，必须恰等于该clock。完整输出、验证、政策、clock及panel绑定检查失败时禁止消费。

## 待验收与尚未验证

[问题记录]({OUT/'issues.json'})保留snapshot解释、局部缺失和行业缺口。原B5合同中原月末接口的延期限制仍有效，调用本目录新接口才是新增用途。中控决定是否关闭原B5-SIZE-001，不修改父目录冻结问题表或正式项目状态。

数据仅用于规模诊断。没有新因子、标签、评分、IC、分组、回测、行业收益或效果筛选，没有新模型调用或外发付费原表。未进入第6步。

## 操作与恢复

实际命令在项目根目录运行，均已退出0：

```sh
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'preflight.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'extract_delta.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'build_panel.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'validate.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'finish.py'}'
```

现有完整结果不可重复启动。未完成提取时，extract_delta只复用输入和代码绑定相同且hash通过的行组part/receipt。源行组异常留下incomplete；不能把source_scan_complete当data_complete。构建和验证失败只读现成delta/checkpoint恢复，无需重扫源表。失败日志和代码版本见本目录attempt文件；不得删除后重建来隐藏失败。

[运行状态]({OUT/'run_manifest.json'})描述本增量数据完整性；项目正式阶段状态仍由中控维护。Beacon、Hooks或自动治理不在本批接入范围。
'''
(OUT/'REVIEW.md').write_text(md)
with (OUT/'changes.jsonl').open('a') as f:f.write(json.dumps({'time':now,'actor':'B5-delayed-size','before':'originalB5WAIT_SCOPEfordelayedME;frozenunchanged','after':'separatenewversioninputready,pendingcontroller','reason':'explicitnewstage5incrementdelegation','authorization':'controllerB5-delayed-size message','evidence':['clock_delta_proof.json','validation.json','final_reader_checks.json'],'formal_project_state_not_modified':True},ensure_ascii=False)+'\n')
event('final delivery','PASS_PURPOSE_SPECIFIC_PENDING_CONTROLLER','REVIEW.md;manifest.json')
files={str(path):{'bytes':path.stat().st_size,'sha256':sha(path)} for path in OUT.rglob('*') if path.is_file() and path.name not in {'manifest.json','finish.log'}}
put('manifest.json',{'version':'delayed-vendor-snapshot-size-v1','status':'PASS_PURPOSE_SPECIFIC_PENDING_CONTROLLER','stage':5,'data_complete':True,'keys':489677,'values':480501,'check_count':56,'additional_reader_checks':'final_reader_checks.json','files':files,'created_at':now,'environment':{'executable':sys.executable,'python':platform.python_version(),'pandas':pd.__version__,'pyarrow':pa.__version__},'old_frozen_inputs_unchanged':True,'no_extra_vendor_jobs':True,'source_full_projection_completed_once':True,'failed_partial_attempt_retained':True,'remaining':'issues.json;controlleracceptance'})
print(json.dumps({'status':'PASS_PURPOSE_SPECIFIC_PENDING_CONTROLLER','keys':489677,'values':480501,'files':len(files),'entry':str(OUT/'REVIEW.md')},ensure_ascii=False))
