from pathlib import Path
from collections import Counter
import json,hashlib
H=Path(__file__).resolve().parent;P=H.parent;ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');R=ROOT/'因子研究与量化选股';U=R/'研究数据/Sharadar研究适用性审查_2026-12-01';C=R/'研究推进_2026-12-01/C_程序规则/delayed_universe_v1'
def load(p):return json.loads(p.read_text())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
meta_paths=[P/'D_收入研发共享输入_v22/manifest.json',P/'D_收入研发共享输入_v22/input_contract.json',P/'D_收入研发共享输入_v22/eligibility_plan.json',P/'D_收入研发共享输入_v22/worker.py',P/'A_完整总体与市场余项_v9/qualification_population_actual.json',U/'review_batch_v2_1/batch_interface_v2_1.json',U/'review_batch_v2/build_membership_v2.py',C/'universe.py',C/'legacy_v2_rule.py',C/'input_interface.json',C/'rule_extraction.json',C/'build_delivery.py',C/'clock_schedule.json',P/'D_余七项核心与总体方案_v21/cohort_contract.json']
pins=[]
for p in meta_paths:
 st=p.stat();b=p.read_bytes();pins.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),mtime_ns=st.st_mtime_ns,role='CODE_OR_PROVENANCE_METADATA_NOT_SOURCE_BODY'))
a9=load(P/'A_完整总体与市场余项_v9/qualification_population_actual.json');expected={e['path']:e for e in a9['source_paths']};actual={e['path']:e for e in pins}
for path in [str(U/'review_batch_v2_1/batch_interface_v2_1.json'),str(U/'review_batch_v2/build_membership_v2.py')]:assert actual[path]['sha256']==expected[path]['sha256']
assert actual[str(C/'universe.py')]['sha256']==a9['source_module']['sha256']
comp=load(H/'pool_comparison.json');four=load(H/'four_class_differences.json');ledger=load(H/'read_ledger.json');rr=load(H/'run_result.json')
assert comp['D24_only']==['SHARADAR:185751','SHARADAR:191495']and comp['D26_only']==['SHARADAR:119352','SHARADAR:192918']and comp['common']==2588
states=[]
for x in four:
 sid=x['security_id'];d=x['D22_monthend'];a=x['A9_decision']
 if a:
  ev=json.loads(a['transition_source_events']);exchange=[e for e in ev if e['type']=='exchange'];assert d['exchange_reconstructed']=='NYSE' and a['exchange_reconstructed']=='NASDAQ' and exchange and exchange[0]['date']=='2021-01-04'
  states.append(dict(security_id=sid,ticker=a['ticker_canonical'],status='CONFIRMED_VENUE_TRANSITION_DATE_STATE',monthend='NOT_NASDAQ/NYSE at2020-12-31close',decision='ELIGIBLE/NASDAQ at2021-01-04close',source_event=exchange,category_same=d['category_snapshot']==a['category_snapshot'],native_class_unchanged=d['permaticker']==a['permaticker'],strict_publicationPIT=False,cache_positions={'D22':{k:d[k]for k in ['_cache_physical_ordinal','_cache_row_group','_cache_row_offset']},'A9':{k:a[k]for k in ['_cache_physical_ordinal','_cache_row_group','_cache_row_offset']}},other_transition_context=ev))
 else:states.append(dict(security_id=sid,ticker=d['ticker_canonical'],status='DECISION_EXCLUSION_CONFIRMED_REASON_UNAVAILABLE_IN_APPROVED_SUBSET',monthend='ELIGIBLE/NASDAQ at2020-12-31close',decision='absent from2590eligible-onlyA9output',exact_decision_reason=None,do_not_infer='Cannot claim lasttradeexit/venuechange/typechange from absence or tickername. Need an existing decision full-row smallprojection beforecause closure.',cache_positions={'D22':{k:d[k]for k in ['_cache_physical_ordinal','_cache_row_group','_cache_row_offset']}}))
save('four_ID_disposition.json',dict(rows=states,pool_same=False,no_forced_alignment=True))
schedule=load(C/'clock_schedule.json')
entries=schedule if isinstance(schedule,list) else next(v for v in schedule.values()if isinstance(v,list))
periods=[x['period_id']for x in entries];i=periods.index('202012');clock=entries[i];assert i==131 and clock['decision_session_close']=='2021-01-04T21:00:00+00:00'
iface=load(C/'input_interface.json')
save('minimal_followup_projection_request.json',dict(status='PROPOSAL_WAIT_CONTROLLER_NO_NEW_BODY_OPEN',purpose='Only recover four qualification rows and exact excluded reasons/lineage; no newpool or indicators',file=iface['data'],file_body_opened_here=False,existing_SHA_evidence=str(C/'input_interface.json'),filters={'period_id':'202012','security_id':comp['D24_only']+comp['D26_only']},columns=['period_id','security_id','permaticker','eligible','eligibility_unknown','eligibility_reason','decision_date','decision_at','exchange_reconstructed','category_snapshot','life_start_date','last_trade_exit_date','last_trade_session_inclusive','exchange_interval_source_line','sic_interval_source_line','life_source_line','transition_source_events','known_at_status'],row_group_proposal=dict(index=131,basis='clock_schedule chronological192periods plus build_delivery one write_table per21052-row period; must verify footer beforedata, not claimed physicalfooterverified',physical_rows_expected=21052),budget=dict(footer_metadata_read_cap=1048576,selected_column_compressed_read_cap=4194304,physical_rows_cap=21052,logical_output_rows_cap=4,RSS_cap=268435456,output_bytes_cap=262144,threads=1,seconds=30),preconditions=['Root adopts plan first','Use frozenSHA/statbinding withoutrehashing135MBfile','Footer mustconfirm group131 carries202012 and expectedrowcount; stop iflayout/columnbytesexceedcap','sameNYdate scope: stored2021-01-04T21:00:01 UTC vsA9exactclose21:00:00 resolve same2021-01-04date underdocumenteddate-state rule; rootacceptmetadataequivalence beforeuse','Only qualification row projection, no rawsource/wholemasterinit query'],not_authorized_now=True))
save('lineage_findings.json',dict(status='PASS_SET_AND_CLOCK_DIFFERENCE_PARTIAL_FOUR_CAUSES',confirmed=['Exactsets differ by2each;2588common,2592union','Currentv2.1entry/build_v2/A9universecode pins unchanged','D22writer extracts canonical monthlyeligibility; A9queryusesdecisiondate Jan4','CHX/PFX difference explainedbydatedpairedNYSEtoNASDAQJan4; category/nativekey unchanged','Noevidence offactorfinite/label filtering inthesequalificationinputs'],unresolved=['NGHC/BMCH excludeddecisionreason absent fromauthorizedeligible-onlyA9file','WhetherD24shouldretaincanonicaloutputpooloruseJan4decisioneligibility iscontrollerpurposecontractdecision, not datarepair'],recommendations=['Keep source/history pools frozen; do not force intersection/union or swap2IDs.','Bind rank-reference-population-clock separatelyfrom output-eligibility-clock. D21 reference_population explicitly canonical; decision_atalone doesnot imply targetpoolhasbeenrequalifiedJan4.','IfcontrollerrequirescommonJan4outputpool, use a namedrole/contextdelta and reevaluate only affected2/2outputeligibility afterapprovedqualifiedinputs; do not recompute historicalrankcohorts orrewriteoldmathreceiptsautomatically.','Ifdifferentfixedprofilesretained, requireAPIrows/receipts todisplayexactpool/version/asof; identical2590countnot equality.','Read only proposedfullqualification4rows afterrootauthorization ifexactremainingcauseisnecessary.'],version_or_type_bug_claimed=False,current_pool_modified=False))
save('input_manifest.json',dict(metadata=pins,authorized_two_payloads=ledger,total_payload_bytes=6790431,opens=2,original_body_reads=0,other_body_reads=0))
save('scope_record.json',dict(effect_stop='STOP_BEFORE_SINGLE_FACTOR_EFFECTIVENESS',latest_AGENTS_delta='2026-12-02 Codexcore tools/skills/MCP; othermodels asneeded, no fullproviderparity/OAuth/cloud requirement; no externalcalls this task',experience_release='7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919',revision=1,entries=['BASE-RESPONSE-STYLE','BASE-GOOGLE-ACCOUNT'],compatibility='shared execution boundary read and unchanged; no unsupported tools/model params',formal_state_modified=False,qualification_pool_modified=False,factors=0,effects=0))
(H/'README.md').write_text('''# A32：两组2590目标资格谱系核查

**结论：两集合确实不同；主要谱系差别已证是资格时钟，不是已观察到的版本或类别规则漂移。四个差异中两项原因闭合，两项排除原因仍需小投影。** 不据此自动认定两用途都合法，也不修改任何池。

| 集合 | 实际资格时钟 | 规模 |
|---|---|---:|
| D22参考池（D24使用） | 2020-12-31 21:00:00 UTC，真实月末会话收盘 | 2590 |
| A9决策池（D26使用） | 2021-01-04 21:00:00 UTC，决策日收盘 | 2590 |

交集2588、并集2592。D24-only为185751/191495；D26-only为119352/192918。当前review_batch_v2_1入口SHA、build_membership_v2代码SHA、A9调用的universe.py SHA均与既有冻结记录一致。D22原worker直接抽取canonical月资格；A9通过相同v2谓词的日期状态wrapper在Jan4查询。v2.1只是接口metadata校正，未改底层v2；没有发现类型/venue规则版本变化来解释本次差异。

## 四个ID

- **119352 CHX**：D22为NYSE/NOT_NASDAQ；A9为NASDAQ/eligible。A9携带2021-01-04有效的配对NYSE→NASDAQ事件、原行4340及交易所区间行5035。native类股和类别不变。
- **192918 PFX**：同样由NYSE转NASDAQ，事件日期2021-01-04、原行15783、交易所区间行18687；附MCC→PFX tickerchange事件15784，不能据更名另造类股或换接公司。
- **185751 NGHC、191495 BMCH**：D22月末eligible，A9决策eligible-only文件中没有。已证其不在决策池，**本轮不能确定具体退池原因**；获准A9文件不含被排除行。不能凭名称、总reasoncounts或同日交易直觉认定lasttrade/venue/type原因。

four_ID_disposition.json和four_class_differences.json保留两缓存的具体资格字段与各自Parquet物理ordinal/RG/offset命名空间，不冒充原始actions/CSV行。两新增类股的事件原定位来自A9既存资格行，没有重读actions原表。

## 用途判断与最小恢复建议

D21已采用cohort合同把reference_population写为canonical各月资格，同时给decision_at Jan4；这两个字段并不代表输出目标池已经在Jan4重验。是否让D24输出也用共同Jan4资格须中控明确，不是自动清洗修复。历史rank/cohort参照池与输出资格时钟必须分开，不因新目标池重写旧历史排名，也不强制两组做交集/并集。

minimal_followup_projection_request.json仅请求既有delayed_eligibility.parquet的四行资格投影，含文件已有SHA、最少列及预算；**尚未打开该文件或其footer**。方案按192月schedule和writer一月一write推定202012为RG131（21052行），须获授权后先验证footer。预算footer1MiB+列块4MiB、逻辑4行、RSS256MiB。其缓存在Jan4 21:00:01查询，A9在21:00:00；wrapper明确按纽约日期状态分类，两者同日，但这个用途等价仍交中控采用，不能伪称盘中/真实发布PIT。

## 实际执行

`.venv-qlib/bin/python -B <本目录>/audit.py`，PID79253、exit0，0.565秒、RSS221478912bytes。两份授权Parquet各一次打开，同buffer SHA校验后仅解码资格列，合计6790431bytes；前后stat相同。D22选出202012的21052行，A9为2590行，逐源读取RG和物理行数见read_ledger.json。D22小rowgroup统计未完全裁剪，真实987RG解码已完整记录，未冒称只解码四行；原价格/财报/actions/原资格大表均0读取。

拥有的两份资格投影留作本轮复核，不重开源。0指标/数学值/效果计算，0新下载，0池修改，0外部模型/原始数据外发。用户有效性测试前停止边界保持；下一投影等待中控新授权。
''')
# Validate source inputs by recordedstat only: no secondpayloadopen.
for e in ledger:
 p=Path(e['path']);s=p.stat();assert(s.st_size,s.st_mtime_ns,s.st_dev,s.st_ino)==tuple(e['after'][k]for k in ['bytes','mtime_ns','dev','inode'])
ready=load(H/'CODE_READY.json');assert hashlib.sha256((H/'audit.py').read_bytes()).hexdigest()==ready['code']['sha256']
save('validation.json',dict(status='PASS_BOUNDED_SET_AND_METADATA_CHECKS_PARTIAL_CAUSES',checks=['2590vs2590unique2eachdifference/2588common','samecanonicalentry+predicate/modulepins','twoNYSEtoNASDAQdatedeventsverifiedfromacceptedrows','twoexcludedreasonsnotinvented','2payloadopens6790431bytes,samebufferhashparse','sourcepreafterstatstable','productioncodeunchanged'],followup_not_executed=True,currentv2_largebody_opened=False,controller_signoff=None))
files=[]
for p in sorted(H.iterdir()):
 if not p.is_file() or p.name in ['delivery_manifest.json','DELIVERY_READY.json']:continue
 b=p.read_bytes();files.append(dict(path=str(p),relative_path=p.name,bytes=len(b),sha256=hashlib.sha256(b).hexdigest()))
save('delivery_manifest.json',dict(status='FROZEN_FOR_CONTROLLER_REVIEW_PARTIAL_CAUSE_CLOSURE',files=files,file_count=len(files),controller_signoff=None));p=H/'delivery_manifest.json';b=p.read_bytes();save('DELIVERY_READY.json',dict(status='DELIVERY_FROZEN',manifest=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),file_count=len(files),controller_signoff=None));print(json.dumps(dict(files=len(files),manifest_SHA256=hashlib.sha256(b).hexdigest(),inputopens=2,factors=0)))
