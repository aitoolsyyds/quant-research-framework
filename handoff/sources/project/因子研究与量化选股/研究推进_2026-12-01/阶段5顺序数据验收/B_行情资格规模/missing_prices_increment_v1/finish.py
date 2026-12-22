"""Finalize bounded overlay review,post-validation reader checks andallfrozen input readback."""
import tempfile,json,subprocess,os,shlex,sys,platform
from pathlib import Path
import pandas as pd,pyarrow as pa
from build_overlay import OUT,STORE,B,read,sha,put
from reader import read_history,ordinary_prices_asof
state=read(OUT/'run_manifest.json');assert state['status']=='COMPLETE' and state['data_complete'];v=read(OUT/'validation.json');assert v['check_count']==103
# The extra guard protects validation binding;the103numeric checks alreadypassed.
with tempfile.TemporaryDirectory(dir=OUT,prefix='final_reader_fixture_') as name:
 root=Path(name)
 for file in ['mapping_contract.json','input_bindings.json','ordinary_price_overlay.parquet','validation.json']:(root/file).symlink_to(OUT/file)
 (root/'run_manifest.json').write_text(json.dumps(state));assert len(read_history('641563',root=root))==639 and len(read_history('641950',root=root))==595
 broken=dict(state,validation_sha256='0'*64);(root/'run_manifest.json').write_text(json.dumps(broken))
 try:read_history(641563,root=root)
 except RuntimeError:pass
 else:raise AssertionError('invalid validation binding accepted')
put('final_reader_checks.json',{'status':'PASS','actual_639_and595_histories_read':True,'changed_validation_binding_rejected':True,'numeric_checks_not_recomputed_oraltered':True})
state.update(reader_sha256=sha(OUT/'reader.py'),final_reader_checks_sha256=sha(OUT/'final_reader_checks.json'));put('run_manifest.json',state)
# Restoreonlythe38changedhistorycounts;allotherqualifiedkeys areunchanged.
old=pd.read_parquet(OUT.parent/'warmup_coverage.parquet');change=pd.read_parquet(OUT/'affected38_keys_before_after.parquet');assert len(change)==38
oldaffected=old.merge(change[['score_month','permaticker']],on=['score_month','permaticker'],how='inner');assert oldaffected.available_daily_sessions_before_clock.eq(0).all()
coverage={str(n):{'before_sufficient':int(old.available_daily_sessions_before_clock.ge(n).sum()),'newly_sufficient':int(change.after_available_ordinary_rows.ge(n).sum()),'after_sufficient':int(old.available_daily_sessions_before_clock.ge(n).sum()+change.after_available_ordinary_rows.ge(n).sum()),'denominator_unchanged':489882} for n in [1,15,21,63,126,252]}
put('coverage_delta.json',{'status':'PASS_DATA_COVERAGE_ONLY','generic_thresholds_not_indicators':coverage,'local_still_short15':change.loc[~change.has15available_sessions,['score_month','permaticker','after_available_ordinary_rows']].to_dict('records'),'other489844keys_unchanged':True,'no_old_coverage_file_changed':True})
issues={'status':'PASS_PURPOSE_SPECIFIC_PENDING_CONTROLLER','remaining':[{'id':'MISSING-PRICE-PRESEP55','status':'UNRESOLVED_LOCAL_ISOLATION','object':'BKHA2024-03-21..2024-05-10:36rows;MACI2024-06-18..2024-07-16:19rows','reason':'before explicit common separation;not certified thisordinaryclass price;cannot substitute secondaryunit ID','evidence':'unresolved_preseparation.parquet;mapping_contract.json','closure':'class-specificpreseparationpriceevidence ifthisuse needed;notrequiredforcurrent38keys'}, {'id':'MISSING-PRICE-WARMUP2','status':'NATURAL_DATA_SHORTAGE','object':'twofirstqualifiedmonths listedincoverage_delta.json','reason':'postseparationordinaryobservations availablebutfewerthan15sessions;do notborrowunit observations','closure':'laterhistoricaldates provideownwarmup;do notfill'}, {'id':'MISSING-PRICE-SNAPSHOT','status':'LIMITED_TO_FIXED_SNAPSHOT_IDENTITY','object':'sourceBKHA/MACI versuscurrentVESI/EVRL','reason':'directsourceID/FIGI/CUSIP proof accepted atcurrent snapshot;not certification thatmappingmetadatawaspublishedateachhistoricaldecision','closure':'no extra provenance requiredfornative snapshot use;differentstrictPITidentityuse needsseparateevidence'}], 'resolved':[{'id':'B5-PRICE-001','status':'RECOMMEND_CONTROLLER_ACCEPT_OVERLAY_FOR38KEYS','fact':'all38qualifiedkeys gainavailablepostseparationordinaryhistory;originalB5files stayreadonly'}, {'id':'OVERLAY-ROUNDTRIP-INDEX','status':'FIXED_RECHECKED','fact':'initialunresolved55DataFrame retained nonrangeindex whileParquet index=False;resetindexbeforewrite;sourcevaluesunchanged','evidence':'build_attempt1_failed.log;validation.json'}]}
put('issues.json',issues)
# Exactbinding andprioracceptedmanifestfiles mustremainunchanged.
assert all(sha(p)==x['sha256'] and Path(p).stat().st_mtime_ns==x['mtime_ns'] for p,x in read(OUT/'input_bindings.json')['files'].items())
for file in [OUT.parent/'manifest.json',OUT.parent/'delayed_size_v1/manifest.json']:assert all(sha(p)==x['sha256'] for p,x in read(file)['files'].items())
now=pd.Timestamp.now(tz='Australia/Melbourne').isoformat();counts=read(OUT/'counts.json')
md=f'''# 缺映射行情的局部overlay

本批1234行ordinary价格overlay已完成，103项检查通过，待中控独立验收。版本missing-prices-overlay-v1。更新时间 {now}。父目录B5、延期市值增量及原64bucket全部冻结未改。

## 当前有效

[本源身份合同]({OUT/'mapping_contract.json'})证明BKHA对应原生类股641563，当前stocks符号VESI；MACI对应641950，当前stocks符号EVRL。全tickers中的insiders条目直接给出相同nativeID，且与stocks条目的FIGI、CUSIP、category一致。此结论不依赖名称近似或relatedtickers猜测。[原始小表证据]({OUT/'native_identity_evidence.parquet'})及[本源行动]({OUT/'local_actions_evidence.parquet'})保留实际输入。

普通股分离日期分别为2024-05-13和2024-07-17。BKHAU641785、MACIU642062属于不同nativeID和FIGI，明确没有合并。分离日前55行继续未赋ordinarypermaticker，保留在[未解决隔离表]({OUT/'unresolved_preseparation.parquet'})，不进入ordinary预热。首次源价格不等于IPO或普通股开始日期。

| 来源 | 原隔离 | ordinary overlay | 仍隔离 | ordinary源范围 |
| --- | ---: | ---: | ---: | --- |
| BKHA | 675 | 639 | 36 | 2024-05-13..2026-11-27 |
| MACI | 614 | 595 | 19 | 2024-07-17..2026-11-27 |
| 合计 | 1289 | 1234 | 55 | 固定快照范围 |

[overlay]({OUT/'ordinary_price_overlay.parquet'})保留来源ticker、ordinal、快照、单位、原价格和时钟。重命名后源价格表仍使用旧符号，按本源nativeID证据连接，不声称旧ticker是当时实际交易符号。源行情为固定快照split-adjusted OHLCV，closeadj和closeunadj各保留原口径，没有二次复权，也不认证经济总收益。

## 资格和预热没有回填

[38键前后明细]({OUT/'affected38_keys_before_after.csv'})列出641563的202405..202512共20个月，以及641950的202407..202512共18个月。资格总键仍489882，未使用未来有价与否删除或新增历史资格。38键全部获得当时已可用的ordinary观察，其中36键达到通用15会话数据长度，两个首月仍不足15，详见[覆盖增量]({OUT/'coverage_delta.json'})。这只是数据覆盖，不是指标或因子计算。

原库45634071行未变。若通过新接口采用本overlay，合并ordinary行数为45635305，仍隔离55行。原B5的warmup覆盖文件和问题表未覆写，由中控决定新版本采用及问题关闭。

## 可复用只读接口

[reader.py]({OUT/'reader.py'})提供 `read_history(permaticker,start=None,end=None,signal_at=None)` 和 `ordinary_prices_asof(permaticker,as_of,start=None,end=None,fields=('close',))`。后一接口仅返回available_at<=awareclock的观察，字段质量标志单独保留，零量不填充也不代表可成交。

例：`ordinary_prices_asof('641563','2024-05-14T20:00:00Z',start='2024-05-13',end='2024-05-13')` 在恰可用时返回首条ordinary观察，前一秒返回空。`read_history` 保留原始观察并给available_by_signal；不提供signal_at时该标志为False。

读取器核完整性、验证/数据/映射绑定和原storemanifest。合并同证券历史时，重复日期、重复ordinal、冲突值或不同类股混入均报错，绝不静默dedupe或覆盖。未涉及证券复用原store，AAPL真实小样已确认逐值不变。ordinary完整范围从明确分离日起算，不能把此前55行补进共同预热。

## 验证、问题和恢复

[103项实际检查]({OUT/'validation.json'})逐项比较1234行和55行与原quarantine的价格、质量及时间字段；核实际日历close/next-sessionclose、完整普通股交易日跨度、精确边界、零量和防冲突行为。[原源见证]({OUT/'source_witnesses.json'})只读4个精确源行组核对首末4条原记录，未全扫45m价格或40m估值源。

[问题记录]({OUT/'issues.json'})保留分离前55行、两个首月预热不足和固定快照身份边界。首次构建因index=False读回丢弃DataFrame筛选索引而失败，失败日志和代码保留；重置本地索引后103项检查通过，没有改源值或冻结产物。

实际执行命令从项目根目录运行，最终均退出0：

```sh
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'build_overlay.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'validate_overlay.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'finish.py'}'
```

已有完整产物禁止重复构建。后续只通过此独立目录读取，不修改旧bucket或manifest。不进行因子、标签、IC、分组、回测、效果或外部模型调用，尚未进入下一阶段。中控维护唯一正式项目状态，本目录仅为技术审阅入口。
'''
(OUT/'REVIEW.md').write_text(md)
with (OUT/'operations.jsonl').open('a') as f:f.write(json.dumps({'time':now,'actor':'B5-missing-prices','scope':'stage5boundedoverlayonly','authorization':'controller explicitmissing_prices_increment_v1','before':'1289quarantine;38eligiblekeys nomappedhistory','after':'1234ordinaryoverlay;55remainisolated;38keysavailable;2shortwarmup','evidence':['mapping_contract.json','validation.json','coverage_delta.json'],'old_frozen_unchanged':True},ensure_ascii=False)+'\n')
put('changes.json',{'time':now,'current_effective':'standaloneordinaryoverlayandnewreader,pendingcontrolleradoption','superseded':'localINCOMPLETE_EVIDENCE andfirstindexroundtripattempt','pending_confirmation':'controlleracceptance,notnewuserauthorization','not_verified':'preseparationordinaryprices,strictidentitymetadatahistoricalpublication,economicreturns','no_formal_state_edit':True})
# Finalartifactmanifest excludesown redirected loguntiltheprocesshasclosedit.
files={str(p):{'bytes':p.stat().st_size,'sha256':sha(p)} for p in OUT.rglob('*') if p.is_file() and p.name not in {'manifest.json','finish.log'}}
put('manifest.json',{'version':'missing-prices-overlay-v1','status':'PASS_PURPOSE_SPECIFIC_PENDING_CONTROLLER','stage':5,'data_complete':True,'overlay_rows':1234,'unresolved_rows':55,'restored_qualified_keys':38,'check_count':103,'files':files,'source_full_scans':0,'big_source_hashes':0,'extra_vendor_jobs':0,'created_at':now,'environment':{'python':platform.python_version(),'executable':sys.executable,'pandas':pd.__version__,'pyarrow':pa.__version__},'oldB5_delayed_and64buckets_not_modified':True,'remaining':'issues.json;controlleracceptance'})
print(json.dumps({'status':'PASS_PURPOSE_SPECIFIC_PENDING_CONTROLLER','checks':103,'restored_keys':38,'ordinary_overlay':1234,'remain_isolated':55,'files':len(files),'entry':str(OUT/'REVIEW.md')},ensure_ascii=False))
