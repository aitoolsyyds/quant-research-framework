from pathlib import Path
from collections import Counter
import csv,json,hashlib
H=Path(__file__).resolve().parent
def load(n):return json.loads((H/n).read_text())
def save(n,o):(H/n).write_text(json.dumps(o,ensure_ascii=False,indent=2)+'\n')
with (H/'target_2590_company_origin_candidates.csv').open() as f:target=list(csv.DictReader(f))
with (H/'candidate_sibling_quote_origins.csv').open() as f:siblings=list(csv.DictReader(f))
s=load('summary.json');r=load('run_result.json');assert r['actual_exit']==0
save('local_holds_and_next_projection.json',{
 'status':'PROPOSAL_WAIT_CONTROLLER_ENTITY_TIME_POLICY_AND_EXACT_CLEANED_PART_BUDGET',
 'source_id':'JKP153:age','numeric_acceptance':False,'controller_signoff':None,
 'entity_scope':{'current_coherent_company_candidates':2533,'unverified_target_CIK_classes':4,'all_candidate_class_ticker_rows':2902,'outside_target_classes':312,'warning':'2902 includes current-only and future-edge-only relationships; not authorized historical company membership. Four unverified CIK rows remain class-local candidates, not issuer fallback.'},
 'local_holds':[
 {'kind':'HISTORICAL_ENTITY_MEMBERSHIP','target_counts':s['relation_support_counts'],'release_need':'Adopt explicit native company/time profile per state. 35 target classes have dated direct relation candidates, not validity/PIT proof. Others not silently joined back from current or post-score edges.'},
 {'kind':'LEFT_BOUNDARY','own_target_classes':686,'current_group_candidate_target_classes':716,'meaning':'source first observation at frozen 1997-12-31 left boundary; real company beginning not identified. Preserve censor flag; no implied IPO or complete economic lifetime.'},
 {'kind':'ANNUAL_ORIGIN','meaning':'firstquarter documentation label is not earliest annual reportperiod; earliest annual dates need accepted cleaned-fundamentals path, entity/ticker context and dimension/asof policy.'},
 {'kind':'ORIGINAL_THIRD_FEED','meaning':'No Compustat returns feed created. Any local quote+annual port must explicitly state omitted original feed and not claim source identity.'}],
 'next_stage_metadata_preflight_only':{'purpose':'Resolve chosen entity policy to an explicit subset of the attached 2902-row ticker whitelist; inventory committed cleaned fundamentals filenames/footers and selected-column byte bounds, not data body.',
 'whitelist_path':str(H/'annual_date_projection_whitelist_PROPOSAL.csv'),
 'possible_fields':['ticker','dimension','reportperiod','date','fiscalperiod','physical source ordinal','native assumed available timestamp','actual published/available if present'],
 'annual_policy_proposal':'ARY annual source dates as one explicit native proposal; do not mix AR/MR dimensions or treat source date as publication. Final choice requires controller adoption and D reader-contract compatibility.',
 'cutoff_proposal':'reportperiod<=2020-12-31 and reader-approved assumed_available<=2021-01-04T21:00:00Z; actual published remains NULL where unknown. Not strict PIT.',
 'compute_allowed_now':False,'body_bytes_authorized_now':0,
 'minimal_body_plan_after_preflight':'One shared selected-column scan over committed parts needed for adopted ticker set, reducing earliest annual dates per ticker then chosen issuer. No financial numeric columns, no one scan per factor or issuer. Explicit physical RG/column compressed bytes, memory and output budget required before execution.',
 'reason_no_body_budget_number':'This scope permits only the five metadata inputs; no cleaned-fundamentals catalog/footer opened. A guessed payload size would not be evidence.'},
 'forbidden':['No phaseB started','No age values or calendar-age arithmetic','No automatic transitive relatedticker union','No effect/IC/labels/backtest'],
 'comparison_breakdown':{'target_earlier_current_candidate_origin':78,'target_relation_by_censor':dict(Counter(x['relation_support_state']+'|'+x['candidate_group_origin_state'] for x in target))}})
save('scope_and_change_record.json',{'task':'A28 target issuer-origin metadata only','authority_sha256':'600e877c4d05cca7dbb62869a9d3381c6085feff2f58455eae670de7b69677ae','previous_A27_unchanged':True,'formal_controller_state_modified':False,'stage':'6 correctness-input preparation','user_stop_boundary':'STOP before any single-factor predictive effectiveness, IC/RankIC, grouped returns, performance selection or backtest effects','execution_observed':r,'inherited_target_context':'accepted v9 Dec2020 target/Jan4 decision eligibility; no new per-warmup ordinary-stock certificate','source_reads':{'authorized_metadata_opens':5,'metadata_bytes':7742551,'original_CSV_price_financial_action_bodies':0},'phaseB_executed':False,'persistent_entry':'README.md and delivery_manifest.json; Beacon rolling telemetry is not sole evidence','controller_signoff':None})
(H/'README.md').write_text('''# A28：目标池公司起点元数据核查

**PASS：授权五份元数据的有界读取、2,590 目标覆盖和交叉检查。PARTIAL：历史公司归属；NOT DONE：JKP153:age 数值计算。** 本包供中控独立验收，不自签公司历史桥、阶段完成或新的已验收来源计数。

## 真实结果

- 2,590 个目标 ID 均唯一、eligible=true，全部匹配到当前主表及报价索引。
- 关系支持：35 个有目标日前的直接同发行人关系候选；263 个仅有目标日后的关系；2,288 个只有当前 CIK；4 个 CIK 未验证。各状态互斥，合计 2,590。
- 当前 CIK 一致的目标涉及 2,533 个公司候选。候选成员总计 2,902 个类股，其中 312 个在目标池之外；未为了 Nasdaq 目标筛选而漏掉这些候选同公司类股。
- 全部 2,902 条报价索引与来源区间表的 ticker/起止日期/行数一致，且 firstpricedate 与实测来源起点一致。这里证明的是 vendor 观察起点，不是 IPO、公司成立或首次历史交易。
- 686 个目标自身报价始于 1997-12-31 左边界；按当前公司候选取最早报价后是 716 个目标，均保留左截断。78 个目标的当前候选公司报价起点早于自身起点。**这些候选日期尚未被批准作历史公司年龄原料。**

## 查看路径与证据边界

`target_2590_company_origin_candidates.csv` 为逐目标去向、关系支持、原类股与当前公司候选起点、左截断及缺口；`candidate_sibling_quote_origins.csv` 保留包括池外成员的原类股、ticker、源索引/区间交叉检查与 A27 派生记录定位；`annual_date_projection_whitelist_PROPOSAL.csv` 是下一阶段可能需要的 2,902 行精确类股/ticker 候选，不是历史 issuer join 白名单。

35 个有早期关系的目标也只具日期级关系候选证据：当前端点解析、无完整有效区间、无真实发布时间的问题继续存在。其余当前或未来关系不回填为 2020 历史公司。4 个未验证 CIK 只保留类股局部候选，不因公司缺失就冒称原 SQL NULL fallback 已成立。没有自动图合并或拼接类股价格。

目标时钟沿用已验 v9 的 2020-12 目标及 2021-01-04T21:00:00Z 决策上下文。本次目标 Parquet 的投影包含身份、eligible 与资格原因，未含实际 timestamp，不能声称从本次文件新验证了该时间戳；更不宣称每个预热 bar 当时的普通股/Nasdaq 资格。见 owned_metadata_validation.json。

## 最小后续提案，尚未执行

`local_holds_and_next_projection.json` 列明实体时间政策、左截断、年度起点和原第三数据流缺口。先由中控选择具名公司/time profile，再以本包候选 ticker 表确定子集，盘点已清洗财报 committed parts 的日期列/footer 字节预算。只需要年度维度与日期/可用时间/定位，不需要财务数值列。firstquarter 不能代替年度起点；AR/MR 和假设可用时钟不得混用。当前没有读取财报 catalog/footer 或 body，故不编造 body 字节预算，也不自行启动 Phase B。

## 执行与复核

命令：项目 `.venv-qlib/bin/python <本目录>/test_public.py`，随后 `audit.py`，最后 `verify_owned.py`。预读 READY 固定代码与十项人工边界检查；五份输入按授权各打开一次，同一缓冲 SHA256 核对成功后解析，前后 bytes/nsmtime/device/inode 相同。真实 PID 67773，exit0，0.626 秒，RSS 177,569,792 字节；总源输入 7,742,551 字节，符合 8 MiB/512 MiB/120 秒预算。精确命令和读账在 started.json/run.log/read_ledger.json。

复核只读取本包已提交的压缩投影，独立重建全部 2,590 个类股与候选公司最小报价、早/晚关系数量，以及 2,902 个成员的索引/区间/定位，全部通过。该为本任务自检，不替代中控独立验收。projected_inputs.json.gz 是本次已授权元数据的可恢复投影，不包含价格或因子值；复核及最终哈希属于本包生成资料读取，未重开五份输入。

原 A27、旧冻结目录和中控正式状态均未修改。0 价格/财报/actions 原表 body，0 年龄值，0 因子效果/标签/IC/回测；在开始单因子有效性测试前停止。交付后等待中控，不自行 Phase B。
''')
entries=[]
for p in sorted(H.iterdir()):
 if not p.is_file() or p.name in ['delivery_manifest.json','DELIVERY_READY.json']:continue
 b=p.read_bytes();entries.append(dict(path=str(p),relative_path=p.name,bytes=len(b),sha256=hashlib.sha256(b).hexdigest()))
save('delivery_manifest.json',dict(status='FROZEN_FOR_CONTROLLER_REVIEW',files=entries,file_count=len(entries),authority_sha256='600e877c4d05cca7dbb62869a9d3381c6085feff2f58455eae670de7b69677ae',source_payload_reopens=0,excluded=['__pycache__'],controller_signoff=None))
p=H/'delivery_manifest.json';b=p.read_bytes();save('DELIVERY_READY.json',dict(status='DELIVERY_FROZEN',manifest=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),file_count=len(entries),controller_signoff=None))
total=sum(p.stat().st_size for p in H.iterdir() if p.is_file());assert total<4194304
print(json.dumps(dict(files=len(entries),manifest_sha256=hashlib.sha256(b).hexdigest(),total_output_bytes=total,original_input_reopens=0)))
