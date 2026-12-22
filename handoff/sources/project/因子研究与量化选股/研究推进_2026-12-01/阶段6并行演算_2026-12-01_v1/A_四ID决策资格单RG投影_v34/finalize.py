from pathlib import Path
from zoneinfo import ZoneInfo
from datetime import datetime
import json,hashlib
H=Path(__file__).resolve().parent;P=H.parent;ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');M=ROOT/'因子研究与量化选股/中控/新中控接手_2026-12-01'
def load(p):return json.loads(p.read_text())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
a=load(M/'四ID决策资格有界投影中控授权_v1.json');rows=load(H/'four_decision_qualification_rows.json');receipt=load(H/'read_receipt.json');proof=load(H/'footer_proof.json');started=load(H/'started.json');old=load(P/'A_两组2590目标差异核查_v32/four_class_differences.json');old={x['security_id']:x for x in old};byid={r['security_id']:r for r in rows};assert len(byid)==4 and set(byid)==set(a['security_ids'])
checks=[];disp=[]
for sid,r in byid.items():
 assert r['decision_date']=='2021-01-04'and r['period_id']=='202012'and r['security_id']=='SHARADAR:'+str(r['permaticker'])and not r['eligibility_unknown']
 o=old[sid];d=o['D22_monthend'];ev=json.loads(r['transition_source_events'])
 if sid in ['SHARADAR:185751','SHARADAR:191495']:
  assert d['eligible'] and not r['eligible'] and r['eligibility_reason']=='AFTER_SOURCE_LAST_TRADE_EXIT' and r['last_trade_exit_date']=='2020-12-31' and r['last_trade_session_inclusive']
  assert any(e['type']=='last_trade_inclusive' and e['date']=='2020-12-31'for e in ev)
  reason='CONFIRMED_LAST_TRADE_DEC31_INCLUSIVE_THEN_EXIT_BY_JAN4'
 else:
  assert not d['eligible']and d['exchange_reconstructed']=='NYSE'and r['eligible'] and r['exchange_reconstructed']=='NASDAQ'
  assert any(e['type']=='exchange'and e['date']=='2021-01-04'and e['from']=='NYSE'and e['to']=='NASDAQ'for e in ev)
  prior=o['A9_decision']
  for field in a['columns']:
   if field=='decision_at':continue
   assert r[field]==prior[field],(sid,field)
  # Root adopted same NY-date effective-state diagnosis ONLY, no intraday timing substitution.
  assert datetime.fromisoformat(r['decision_at']).astimezone(ZoneInfo('America/New_York')).date()==datetime.fromisoformat(prior['decision_at']).astimezone(ZoneInfo('America/New_York')).date()
  reason='CONFIRMED_JAN4_PAIRED_NYSE_TO_NASDAQ'
 disp.append(dict(security_id=sid,ticker_context=d['ticker_canonical'],monthend_eligible=d['eligible'],decision_eligible=r['eligible'],reason=reason,stored_decision_reason=r['eligibility_reason'],source_events=ev,life_source_line=r['life_source_line'],exchange_source_line=r['exchange_interval_source_line'],cache_physical_ordinal=r['_cache_physical_ordinal'],row_group=r['_cache_row_group'],row_offset=r['_cache_row_offset'],strict_release_PIT=False))
assert receipt['source_opens']==1 and receipt['decoded_RG']==[131] and receipt['physical_read_counts']['BODY']==proof['total_compressed_bytes']==497685
assert receipt['physical_read_counts']['FOOTER']==983457 and receipt['physical_rows']==21052 and receipt['logical_rows']==4
assert sum(x['actual']for x in receipt['reads'])==1481142
# Source stat only; no reopening or full hash.
s=Path(a['source']['path']).stat();sb=started['source'];assert(s.st_size,s.st_mtime_ns,s.st_ino,s.st_dev)==(sb['bytes'],sb['mtime_ns'],sb['inode'],sb['dev'])
for e in load(H/'CODE_READY.json')['files']:assert hashlib.sha256(Path(e['path']).read_bytes()).hexdigest()==e['sha256']
save('four_ID_cause_closure.json',dict(status='PASS_FOUR_QUALIFICATION_CAUSES_WITHIN_ADOPTED_DATE_STATE_MODEL',rows=disp,all4_causes_explicit=True,previous_A32_unknown_two_now_resolved=True,A32_frozen_unchanged=True,no_pool_alignment_performed=True,controller_signoff=None))
save('validation.json',dict(status='PASS_BOUNDED_FOUR_ROW_PROJECTION',checks=['footerRG131 stats exactly202012 and21052rows','exact18approvedcolumns andcompressedbytebound beforebody','onefilehandle,oneRG,noothergroupbody','4uniqueIDs unchangednativeclass','lasttradeinclusiveDec31 observedthenJan4excluded2','pairedJan4NYSEtoNASDAQ2','A9acceptednew2all18fieldsagreeexceptexplicit1secdate-scopeadoption','actualreadguardfooter983457/body497685','sourcebytes/nsmtime/device/inodeunchanged','pre-readcodeSHAsunchanged'],data_reads_total=1481142,original_data_bodies=0,full_file_hash=False,coverage_increment=0,effects=0))
meta=[]
for p in [M/'四ID决策资格有界投影中控授权_v1.json',Path(a['frozen_SHA_basis'])]:
 b=p.read_bytes();meta.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()))
save('input_manifest.json',dict(metadata=meta,source_frozen_pin=a['source'],source_current_stat=sb,frozen_checksum_not_recomputed=True,actual_open_ranges_receipt=str(H/'read_receipt.json'),prior_A32_owned_evidence=str(P/'A_两组2590目标差异核查_v32/four_class_differences.json'),price_financial_actions_bodies=0))
(H/'README.md').write_text('''# A34：四ID决策资格单RG投影

**PASS：在已采用的vendor有效日期资格诊断模型内，A32四个差异的原因全部闭合。** 未对齐或修改任何池；这不是原始公告PIT、价格/成交时点或指标数值验收。

| ID/代码背景 | Dec31月末资格 | Jan4决策资格 | 缓存中明确的原因/定位 |
|---|---|---|---|
| 185751 NGHC | NASDAQ、合格 | 不合格 | AFTER_SOURCE_LAST_TRADE_EXIT；最后交易日2020-12-31且当日包含，life行13029 |
| 191495 BMCH | NASDAQ、合格 | 不合格 | 同上，life行2632 |
| 119352 CHX | NYSE、不合格 | NASDAQ、合格 | 2021-01-04配对转所，事件行4340、区间行5035 |
| 192918 PFX | NYSE、不合格 | NASDAQ、合格 | 同日配对转所，事件行15783、区间行18687；更名MCC→PFX事件15784保留，不另造类股 |

四行含事件、实际Parquet物理ordinal/RG/offset与原派生事件定位，见four_decision_qualification_rows.json/parquet和four_ID_cause_closure.json。没有打开这些事件的原表，只消费获准既存资格缓存。

## 真实读与门槛

项目 `.venv-qlib/bin/python -B <本目录>/project.py`，PID81586，exit0，0.154秒，RSS130727936bytes。

- 源文件只一个rb句柄；先读header4、tail8及已限长footer。实际footer983457bytes≤1MiB。
- metadata证明RG131的period_id min=max=202012、21052行、指定18列总压缩497685bytes≤4MiB，随后才开放这些列块的精确字节范围。
- `pre_buffer=False`并传已解析metadata，实际BODY读取497685bytes，与18列压缩总和相等；只解码该RG，过滤输出4个唯一ID。总源读取1481142bytes，没有全读或重hash135148712bytes文件。
- 每个read/readinto在源读取前核累计cap与允许offset范围；9项人工守卫检查覆盖footer超长、cap/range、错误月/RG行数/列/压缩量。不是OS安全沙箱声明。
- source冻结SHA依既有input_interface及本次授权；当前stat前后相同，全内容SHA未重算。CODE_READY在真实footer打开前固定，收尾SHA仍一致。

本缓存decision_at为Jan4 21:00:01 UTC，A9为21:00:00；仅依本次中控明确采用，二者在既存纽约同日effective-date资格模型中比较。两新增ID的其余指定字段与A32中既有A9行一致。不得把这1秒等价扩展为真实公告、价格、成交或任意featureclock替换。

## 后续处置

两集合都是2590而ID不同，是canonical月末与Jan4日期状态的实际差别；现在四项原因都有证据。但D24是否应保留canonical输出目标，或另采用与D26相同的Jan4输出资格，仍是中控的用途合同选择。必须分开历史排名参照池与输出资格时钟，不自动改历史rank/cohort、不强制intersection/union、不得把未计算输入补0。

A32原报告与unknown状态保持历史冻结，本包作为原因补充；B/D/中控正式状态未改。0新数学、0指标、0标签/IC/分组收益/回测。完整readledger、footer证明及交付SHA供中控独立验收，用户有效性测试前停止边界继续保持。
''')
files=[]
for p in sorted(H.iterdir()):
 if not p.is_file()or p.name in ['delivery_manifest.json','DELIVERY_READY.json']:continue
 b=p.read_bytes();files.append(dict(path=str(p),relative_path=p.name,bytes=len(b),sha256=hashlib.sha256(b).hexdigest()))
save('delivery_manifest.json',dict(status='FROZEN_FOR_CONTROLLER_FOUR_CAUSE_REVIEW',files=files,file_count=len(files),controller_signoff=None));p=H/'delivery_manifest.json';b=p.read_bytes();save('DELIVERY_READY.json',dict(status='DELIVERY_FROZEN',manifest=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),file_count=len(files),controller_signoff=None));print(json.dumps(dict(files=len(files),manifest_SHA256=hashlib.sha256(b).hexdigest(),source_reads_total=1481142,pool_changes=0)))
