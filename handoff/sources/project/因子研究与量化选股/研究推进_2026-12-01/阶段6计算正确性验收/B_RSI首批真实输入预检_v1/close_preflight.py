"""Close bounded metadata preflight; no quotes read until I/O scope is resolved."""
from pathlib import Path
import json,hashlib,sys
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;BOARD=H.parents[2]
def load(p):return json.loads(Path(p).read_text())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def main():
 io=load(H/'reader_io_preflight.json');sel=load(H/'selected_eligibility_rows.json')
 assert io['source_price_body_reads']==0 and [r['permaticker'] for r in sel]==[107345,108317,108939]
 source=load(BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json')
 contract=dict(schema_version='RSI-real-input-contract-candidate.1',origin='REAL',status='DRAFT_WAIT_READER_IO_SCOPE_NO_PRICE_PACKET',compute_allowed=False,artificial_input_compatible=False,
  source_id='TALIB::RSI',purpose='stage6_real_input_preparation_only',target_month=202012,observation_endpoint='2020-12-31',
  score_at='2021-01-04T21:00:00+00:00',score_clock_model='legacy-first-strictly-next-XNAS-session-close-v1-assumption',
  actual_published_at=None,actual_available_at=None,assumed_available_at='2021-01-04T21:00:00+00:00',
  qualification=dict(entry=bind(BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json'),cohort_anchor='202012 endpointmonth eligibility v2.1',selection='eligible month rows;permaticker exact numericalascending first3; no replacements',selected_ids=[107345,108317,108939],assumptions=source['membership_assumptions'],not_claimed='not unconditionally perfect historicalcoverage/notdelayedclock tradingqualification; no authorportfolio orordereligibility claim'),
  input_window=dict(start='2018-01-02',end='2020-12-31',expected_sessions_per_ID=756,grid_file='expected_sessions.csv',source_field='stocks.close',units='USD/fixed-snapshot split-and-stockdividend-adjusted share',snapshot='sharadar-full-history-2026-12-01-fixed-snapshot',source_basis='not closeadj/not closeunadj; no second adjustment'),
  seed_prefix=dict(version='RSI14_daily_20180102_seed_prefix_PROJECT_CANDIDATE_v1',start='2018-01-02',declared_prefix_not_listing_history=True,period=14,lookback=14,minimum_continuous_bars=15,finite_gap_policy='pending explicit C/controlleradoption; neverdrop/compress grid, neverfill0; retaininvalidreasons',first_possible_index=14,actual_seed_date=None),
  scaling_rule=dict(RSI='For sameclass positivepostendpoint split-scale common across entireprefix, gains/losses scale together so homogeneous ratio cancels; must preserve exactsnapshot/relativeactionbasis andnumericalprecision tests. Not absolutehistoricalquote or measuredPIT claim',SMA='not covered: SMAabsolutelevel scales, cannot reuseRSIcancellation asnominalprice justification'),
  reader=dict(preferred_signed_purpose='missing-prices-overlay-v1',current_unified_entry='A_阶段5统一入口收尾_v1/reader.py Stage5Reader',logical_return_cap_per_ID=800,logical_return_cap_total=2400,output_bytes_cap=16777216,physical_decode_rows_preflight_upper=2140645,physical_decode_scope_approved=False,price_read_performed=False),
  required_columns=['security_id','native_security_id','source_snapshot_id','parquet_physical_ordinal','source_row_group','source_row_offset','date','close','field_issue_mask','purpose_field_quality_ready','bar_close_at','assumed_available_at','published_at','available_at','availability_model_id'],
  quality=dict(purpose_close_mask=776,mask_rule='(field_issue_mask &776)==0; finitepositive close anddeclaredobservations/date/native conditions independentlyretained',observed_quote_rows=None,gap_counts=None,nonfinite_counts=None,quality_counts=None,reason='NOT_READ_BUDGET_SCOPE_WAIT;unknown counts not0'),
  price_packet=None,input_values_sha256=None,RSI_values_computed=0,signal_scores=0,future_labels_read=0,external_models=0,
  consumer_note='C must not construct ArtificialInput fromthis REAL contract orcompute before actualpacket+rootacceptance. This is not a readyRealInput object.')
 save('real_input_contract_candidate.json',contract)
 save('issues.json',[dict(id='B-RSI-INPUT-IO-001',status='WAIT_SCOPE_BEFORE_PRICE_BODY',severity='LOCAL_SCOPE',object='3targetnative pricewindow 2018-01-02..2020-12-31',observed=dict(target_return_rows_upper=2268,allowed_return_rows=2400,oldpurpose_internal_overlay_rows_eachcall=1234,currentprojected_typeddecoderows_upper=2140645,uncompressed_allcolumns_upper_bytes=202265572),reason='Existingreader resultcaps do not enforcephysicalsource decode<=2400rows. No authorizedpricebody readperformed; do not conceal internalI/O',resolution='Controller clarify capasreturnedtargetsource rows andexplicitlypermitboundedexistingtypedreaderI/O OR approvea narrowerexistingrowlocator/read path. No newproductionstore/recleaning required',unaffected='selectedIDs,eligibility andcalendar/clock fixed; no replacement byfutureeffect orcoverage')])
 save('completion.json',dict(status='PASS_SELECTION_CALENDAR_CLOCK_METADATA;WAIT_SCOPE_PRICE_INPUT',selected_ids=[107345,108317,108939],expected_sessions=756,score_at_utc='2021-01-04T21:00:00+00:00',source_price_body_reads=0,price_rows_returned=0,RSI_values_computed=0,future_labels=0,external_models=0,background_jobs_started=0,commands=[dict(script='preflight.py',exit=0),dict(script='close_preflight.py',exit=0)],at_utc=datetime.now(timezone.utc).isoformat(),task_complete=False))
 (H/'README.md').write_text("""# RSI首批真实输入预检 v1

当前状态：PASS_SELECTION_CALENDAR_CLOCK_METADATA；价格输入暂停于WAIT_SCOPE，尚未交付可计算价格packet。入口为本README、reader_io_preflight.json、real_input_contract_candidate.json和issues.json。

已实际完成：
- 只从唯一v2.1资格入口读取202012 eligible月份投影，共2590个合格ID，按permaticker数值升序固定前三个107345、108317、108939；无缺失替换、无未来收益筛选。
- 端点2020-12-31；按已签收firststrictnextsessionclose模型，明确评分/端点假设可用时钟为2021-01-04T21:00:00+00:00。
- 2018-01-02至2020-12-31共756个声明日历会话/证券，保存每会话观测close时钟及下一会话假设可用时钟。不是截至上市全历史；seed-prefix项目版本已登记为候选，尚无实际seed日期。
- 只核现成3个目标bucket footer和reader代码，不读价格body，不重扫字符串Parquet/ZIP、不重hash原大包。

预算问题是真实I/O边界，不是行情损坏：
每证券最多756个目标返回行，可满足800上限；三证券目标网格2268行也小于2400，输出预算16MiB。但missing-prices-overlay-v1普通purpose函数每调用会整读1234行overlay价格body后再过滤；统一签收入口可严格限制结果行/字节，却仍可能解码3个bucket共2,140,645行，footer全部字段解压上界202,265,572字节。当前授权“源行”若指物理解码行，该路径不满足，故未开始价格body读取。

需要中控明确：2400限额是否是所选证券返回行，并允许现成typedreader的有界bucketI/O；或另给已存在精确行定位/读取范围。无需重建清洗层，也不在等待时偷偷扩大源读取。

real_input_contract_candidate.json标origin REAL，status DRAFT_WAIT_READER_IO_SCOPE_NO_PRICE_PACKET、compute_allowed=false。价格packet、实际缺价/非有限/质量counts均为null/NOT_READ，不能将0次读取误写为0个缺价，不能包装为ArtificialInput或交C计算。

固定快照close为split/stockdividend-adjusted USD/share。RSI同股齐次比率在postendpoint统一正比例缩放的条件下抵消，合同明确relativeeventbasis/数值边界；不能推广成SMA绝对价或历史名义价格的PIT声明。实际发布时间保持NULL，既有available_at模型结果应明确标assumed_available_at。既有资格回推假设保留，不用延期时钟推称真实成交资格。

当前未计算任何RSI、评分、标签、IC、分组或回测；未读取未来标签，未向外部模型发送真实原料，无后台任务。局部reader预算未明确，不把任务标完成。root确认范围后才读取价格并给出真实质量counts/seed/packet；本包保留预检现场。

实际命令：
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/preflight.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/close_preflight.py

两个脚本实际退出0；源读取范围见selection_proof、preflight_inputs及footer证据。manifest仅绑定本独占输出，正式项目状态由中控维护。
""")
 for b in load(H/'preflight_inputs.json'):assert bind(b['path'])==b
 own=[bind(p) for p in sorted(H.iterdir()) if p.is_file() and p.name!='manifest.json']
 save('manifest.json',dict(version='B-RSI-real-input-preflight-v1',status='WAIT_SCOPE_PRICE_BODY_NOT_READ',files=own,file_count=len(own),origin='REAL',task_complete=False,prices_read=0,factor_values=0,controller_signoff=None,self_excluded=True))
 print(json.dumps(dict(status='WAIT_SCOPE;metadata_complete',files=len(own),selectedIDs=[107345,108317,108939],quote_body_reads=0)))
if __name__=='__main__':main()
