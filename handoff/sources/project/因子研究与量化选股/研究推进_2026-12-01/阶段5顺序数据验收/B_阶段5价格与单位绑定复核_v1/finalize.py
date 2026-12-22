"""Finalize draft role-level patches and evidence; metadata/code only."""
from pathlib import Path
import json,hashlib,sys
from datetime import datetime,timezone
H=Path(__file__).resolve().parent
def load(n):return json.loads((H/n).read_text())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def main():
 assert load('contract_checks.json')['status']=='PASS_ARTIFICIAL_INPUT_CONTRACT_CHECKS'
 bindings=load('input_bindings_before.json');assert all(bind(b['path'])==b for b in bindings)
 overlay=load('price_use_binding_overlay_draft.json');patches=[]
 for r in overlay['entries']:
  n=r['source_id'].split(':')[-1]
  patch=dict(source_id=r['source_id'],match='source_id plus role; never global field rename',target='stage6_required_validation_conditions.explicit_input_bindings and role-level effective routes',base_prc_binding=['stocks.close'],disposition=r['disposition'])
  if n=='Price':
   patch.update(role_bindings=[dict(role='prc_nominal_endpoint',fields=['stocks.closeunadj'],consumer_request="ordinary_prices_asof(...,fields=('closeunadj',))",additional_conditions=['exact original source endpoint retained','source available_by_signal true','purpose field6 quality','positive finite for later log; no log computed here'])],forbidden=['default fields=(close,)','generic monthlybar.close','unavailable endpoint silently replaced by previous day'])
  elif n in ['High52','TrendFactor']:
   patch.update(role_bindings=[dict(role='P = abs(prc)/cfacpr source subexpression',candidate_field='stocks.close',validation='already-adjusted P candidate; validate equivalent relative event factors before adoption',cfacpr='dimensionless derived factor if explicit source-expression route retained, not a USD price field',forbidden='feeding already-adjusted close to prc and then dividing by cfacpr again')])
   if n=='TrendFactor':patch['role_bindings'].append(dict(role='monthly nominal abs(prc)>=5 regression filter',fields=['stocks.closeunadj'],other_local_hold='historicalNYSE/all-exchange training andsame-scopeME/returns not supplied by Nasdaq-only eligibility'))
  elif n=='GrAdExp':patch.update(role_bindings=[],prc_gate='NOT_APPLICABLE_TO_ACTIVE_PREDICTOR; keep separate ME filter/financial gate')
  elif n=='EarningsStreak':patch.update(role_bindings=[dict(role='source IBES_EPS_Adj.price',fields=[],status='HELD_MISSING_ORIGINAL_FEED_BASIS')],prc_gate='WRONG_SOURCE_ALIAS_NO_CLOSEUNADJ_SUBSTITUTION')
  else:patch.update(role_bindings=[dict(role=r['input_role'],candidate_fields=r['proposed_price_fields'],joint_unit_gate=r['required_conditions'])])
  patches.append(patch)
 save('role_patch_application_draft.json',dict(status='DRAFT_NOT_EFFECTIVE',base_registry=overlay['base_registry'],precedence='Only after explicit controller adoption and basehash check, rolepatch overrides corresponding legacy symbol mapping; it never clears unrelated D/C or source-definition gates. Conflicting role patches fail closed.',atomic_units='price basis + share/volume unit + entity + endpoint + availability model/version must travel together',entries=patches,stage6_can_start=False))
 save('change_log.json',dict(at_utc=datetime.now(timezone.utc).isoformat(),authorization='Controller current stage5 metadata price/unit review task',changes='New independent draft overlay only; old A/C/B/D files untouched',observed_source_evidence=[
 'Price nominal abs(prc), CRSPMonthly signed BA reconstruction; nominal closeunadj candidate',
 'High52 source comments explicitly establish same-security vintage scaling cancellation, not absolute nominal level',
 'TrendFactor adjusted P plus nominal5 filter andNYSE size breakpoint are active source estimator code',
 'CRSPMonthly vol/1e6 andshrout/1000 to millions; CRSPDaily has no monthly volume transform',
 'EarningsStreak reads IBES price, GrAdExp does not actively readprc',
 'beta MarketCapitalization is market usdval normalized July1962, not individual cap',
 'globaldailyUSD already source-scaled6; legacy million-source wrappers/panelUSD outputs remain separate correct routes'
 ],adoption='PENDING_CONTROLLER;no global536 signoff or registry reclassification',source_data_body_reads=0))
 save('issues.json',[
 dict(id='PRICE-NOMINAL',status='DRAFT_FIELD_REBIND_REQUIRED',affected='Price and othernominal roles',evidence='role_patch_application_draft.json',impact='fixedsnapshot splitadj level cannot be nominal; exact endpoint time condition remains'),
 dict(id='PRICE-ADJUSTED-RATIOS',status='CONDITIONAL',affected='High52/TrendFactor',impact='common future scale can cancel homogeneous ratios; no double cfacpr, relative eventbasis andwindow coverage require stage6 validation'),
 dict(id='TREND-ESTIMATION',status='LOCAL_HELD',affected='TrendFactor ready proposal',impact='active sourceNYSE decile/all-exchange coefficient training andME/returns not certified by historicalNasdaqpool. No Nasdaq-only source replacement adopted'),
 dict(id='VOLUME-JOINT-UNIT',status='LOCAL_HELD',affected='DolVol/Illiquidity/VolMkt/beta',impact='source monthly volume million vs daily reported volume, fixedsnapshot price/volume reciprocity andmonthly split aggregation not numerically certified; keep source-specific joint unit gates'),
 dict(id='SOURCE-ROLE-MISMATCH',status='LOCAL_HELD',affected='beta5/EarningsStreak',impact='market normalized aggregate !=individual cap; IBESprice!=CRSPprc'),
 dict(id='DAILY-MONEY-HANDOFF',status='NO_OBSERVED_EXISTING_OUTPUT_FAULT;NEW_UNVERSIONED_HANDOFF_HELD',affected='125explicitmarketcap consumers; EVguardalso defined but0explicitEVroutes',impact='rawmillion builder andglobalUSD must beversioned; no double1e6; currentpanelsUSDnotrescaled'),
 dict(id='CLOCK-SCOPE',status='RETAIN_LOCAL_ENDPOINT_HOLD',affected='all requested sourceendpoint windows',impact='oldassumed nextsessionclock !=actualdelivery, globalactualNULL !=PIT. Atcanonical+1sec monthend sourcequote can beunavailable; no silentprior-date substitute'),
 dict(id='GLOBAL-CLEANING',status='NOT_REOPENED',affected='14table cleaning',impact='these are usebinding restrictions, not globaltypedstorage failure; no sourceRG/body read'),
 ])
 ready=load('five_ready_review.json')
 table='\n'.join('| '+r['source_id'].split(':')[-1]+' | '+{
 'Price':'名义closeunadj字段可直接支持；精确端点/时点仍须满足',
 'High52':'条件：已复权P候选，禁止二次cfacpr，验证同窗尺度抵消',
 'TrendFactor':'局部held：双价格角色可分清，作者训练股票池/NYSE断点和ME尚未闭合',
 'DolVol':'局部held：作者月量为百万份；跨拆股月量与月末价格须联合转换',
 'Illiquidity':'局部held：同日价格量单位互反、历史收益窗口和来源规则待核'
 }[r['source_id'].split(':')[-1]]+' |' for r in ready)
 (H/'README.md').write_text("""# 第5步价格与单位绑定复核草案

当前人工查看入口：本README、price_use_binding_overlay_draft.json、role_patch_application_draft.json、five_ready_review.json、money_handoff_contract_draft.json、issues.json。
结论为 **PASS_METADATA_REVIEW_WITH_LOCAL_HELD_DRAFTS**；所有覆盖层仍DRAFT，待中控采用。旧1153 registry和536提案未改，未宣称有效因子或第6步已授权。

## 原5项ready逐一结论

| 用途 | 本次结论 |
| --- | --- |
"""+table+"""

Price的直接支持仅指基础名义字段可选，不是原用途现在可无条件计算。消费者必须显式请求closeunadj并用其字段质量位，保留作者精确月末端点。既有B时点模型是严格下一交易日收盘；月末后1秒可能尚不可用，不得改用前一日悄悄替代。

High52/TrendFactor的P是作者abs(prc)/cfacpr中间表达式；若已使用stocks.close作为P候选，不能再除一次cfacpr。cfacpr是无量纲，不是closeunadj价格字段。同窗未来公共比例可能抵消，但绝对价格门槛不会抵消。历史as-of单位、事件基准、月末最后有效值及部分窗语义仍须对应原代码验证。

## 23用途和角色

覆盖层按source_id+角色覆盖，不能对23项全局改名。完整23行含版本、实际源码hash/行证据、候选字段、直接/条件/局部held及第6步条件。Price等绝对价格、股息/预测每股金额分母、price×shares、price×volume、相对复权窗口分别处理。

两项具体原符号绑定限制：EarningsStreak活跃代码的分母是IBES_EPS_Adj.price，与actual/meanest的单位共同定义，不能换成CRSP行情prc。betaCC/CR/RC/RR/Net的MarketCapitalization是monthlyMarket.usdval按1962年7月归一的市场指数（源码含缺基期时首值回退），不能接单股daily.marketcap。GrAdExp活跃代码没有prc输入，不能因通用映射列出prc就给它加不适用的价格阻断；其原ME筛选与财报门槛仍保留。

TrendFactor源码中的NYSE断点与跨交易所训练筛选发生在回归估计前，属于算法输入，不是可直接忽略的参考组合筛选。当前Nasdaq研究范围不自动提供作者训练总体，也不授权另造Nasdaq版定义。

## daily新旧单位连接

125个registry条目显式引用daily.marketcap，0个显式引用daily.ev；EV同样适用新USD单位协议，但不虚构现有EV消费者。只给source_id引用索引，不复制1153定义。

- 旧原始daily/检查点输入是USD millions，旧builder乘1e6一次，保持正确旧语义。
- 新common daily.ev/marketcap已按scale_power10=6规范成USD，消费者到USD应额外scale0。
- 旧canonical/delayed面板的vendor_reported_marketcap_snapshot_USD已经USD，不再乘1e6。
- 新USD不能按同名列直接塞进source_marketcap_millions。需要中控采用明确版本连接；目前只是合同草案，不是生产适配器。
- canonical与192个已绑定延后时钟仍分开，latest-first/质量/陈旧政策不变。global actualNULL不自动提供历史可用时刻，vendor snapshot也不变成精确class/companyME。

## 实际检查和证据边界

review.py实际读取35个元数据/代码/缓存字典输入，前后hash绑定一致。verify_draft.py通过42项人工合同检查：版本/单位错配拒绝、double1e6边界、价格角色、同日互反量纲、跨拆股月度聚合反例、未来共同尺度抵消及名义门槛反例、已声明时点模型前/恰时刻/未知NULL。全部是人工fixture，不含真实逐股值，不是因子数值或效果测试，不证明真实vendor量单位已验。

所有源码版本固定OSAP9f053398c4995651d822e90d81526d0644c6f3e5路径，实际文件hash记录于输入绑定。字段basis来自本地官方field_dictionary.csv；价格基准及daily全表签收只读复用中控回执。源代码/元数据可复查，未import旧wrapper或读取任何行情、财报、行动、checkpoint/panel body，原始RG读取0。无外部模型调用，没有采购、下载、因子/IC/效果。

实际命令：

    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/review.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/verify_draft.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/finalize.py

Python环境和绝对命令见environment.json；三个命令实际退出0。无后台作业。manifest.json绑定本批全部文件。重要判断/证据、局部问题与待采用状态写在change_log.json和issues.json；不以本草案改正式中控状态。完成后停止等中控，不自行推进第6步。
""")
 save('completion.json',dict(status='DRAFT_DELIVERED_PENDING_CONTROLLER',actual_commands=[dict(script=n,exit_code=0) for n in ['review.py','verify_draft.py','finalize.py']],original_data_body_reads=0,RG_reads=0,production_writes=0,external_models=0,background_processes_started=0,at_utc=datetime.now(timezone.utc).isoformat()))
 own=[bind(p) for p in sorted(H.iterdir()) if p.is_file() and p.name!='manifest.json']
 save('manifest.json',dict(version='B-stage5-price-unit-binding-review-v1',status='DRAFT_PENDING_CONTROLLER_ADOPTION',files=own,file_count=len(own),input_bindings='input_bindings_before.json/input_bindings_after.json',input_files=35,source_data_body_reads=0,registry_modified=False,controller_signoff=None,stage5_signoff=None,self_excluded=True))
 print(json.dumps(dict(status='PASS_DRAFT_FINALIZED',files=len(own),price_uses=23,ready_review=5,money_uses=125,checks=42)))
if __name__=='__main__':main()
