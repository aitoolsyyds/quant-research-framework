from pathlib import Path
from datetime import datetime,timezone
from collections import Counter
import json,hashlib
H=Path(__file__).resolve().parent;PAR=H.parent;P=PAR.parent;BOARD=P.parent

def ref(p):p=Path(p);return{'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def item(name,path,status,can,cannot):return{'component':name,'binding':ref(path),'status':status,'accurate_reuse':can,'not_supported_or_preconditions':cannot}
reuse=[
 item('source-first month operator',PAR/'A_市场66与月窗组件_v8/high52.py','REUSE_SIGNED_OSAP_HIGH52_OPERATOR','currentmonth lastnonnullP / current+11priorcalendar monthlymax skipNULL, observedsource rows retained','consumer mixedNULL is separately unresolved; not JKP120count/marketmask ornominal Price'),
 item('monthly calendar lineage',PAR/'A_多字段48技术组件_v7/monthly_session_lineage_index.json','REUSE_METADATA_ONLY','fixed3 x277month source/ordinal/session pointer index; month boundaries','1997-12 isone cacheboundaryday; index not price/ret/monthlyvol/IPO/observedage; no endpoint fallback authority'),
 item('full2020 namespace cache',PAR/'C_全命名空间2020共享行情缓存_v1/input_manifest.json','REUSE_AFTER_SOURCE_PURPOSE_BINDING_AND_READ_AUTH','253sessions allnamespace sparse sameclass OHLCV/closeadj withsourceclock, units,fieldmask andlocators; actualfactorpopulation canbe selectedbydeclaredpurpose','2020 only, cannot supply5/20year monthlyreturn warmup or72monthtailregression; not stock closeunadj orCRSPret helper; do not re-read for thisreview'),
 item('fixed3long calendar packet metadata',PAR/'A_共享价格计算组_v2/shared_OHLCV_cache_v1/read_result.json','REUSE_SIGNED_FIXED3_INPUT_SCOPE','accepted fullgrid17367 + fieldbasis metadata, includescloseunadj forapprovednominalrole; canboundrequestedhistoricalwindows','source observationsnot allvirtualslots; cannot assign age277or countbeforefirstsource; cannot prove CSquantiles from3IDs'),
 item('RF numericreader',P/'阶段5顺序数据验收/A_用途合同/rf_support/rf_reader.py','REUSE_EXACT_APPROVED_ROUTE_ONLY','explicit daily or monthlydiv21 routes remain distinct; no zero fallback','monthlydiv21 require approvedretrospectivepurpose+full actualdependency dates timegate; doesnotprovemktrf market-datecoverage'),
 item('RF completedmonth timegate',P/'阶段5顺序数据验收/A_用途合同/rf_disposition_increment_v1/time_gate.py','REUSE_APPROVED_LIMITED_RETROSPECTIVE_TIME_MODEL','economic_dependency_end andresearch_use_not_before for every dependencyRFmonth, realholiday/DSTcalendar','not historicalpublishedavailableat; max all actualdependencydate months, not just endpoints; do notrun now'),
 item('v2.1 historical qualification query',P/'C_程序规则/delayed_universe_v1/universe.py','REUSE_ACCEPTED_CONDITIONAL_HISTORY_METADATA','nativeclass and same-date eligible pools forresearch outputs/declaredprojectmarketpopulation; paired/backcast/transition flags','notsourceCRSPmarketuniverse orissuerage; rawsameclasshistoricalprice notrequireNASDAQmembership atallold days'),
 item('centered covariance/variance primitive',PAR/'C_横截面时序组合计算_v2/operators.py','REUSE_PURE_FINITE_PAIR_MATH_WITH_NEW_SOURCE_WRAPPER','finite paired calendar-time/volume vectors after sourcewindow andmin30 null-drop; beta=cov(x,v)/var(x) and separatemeanvol','sourcehelper current strictfulllist notautomaticdrop; no direct TA fixedrow slope or stableRSQR R² output substitution; A owns minimalwrapper'),
 item('legacy strict monthlyprice ratio',BOARD/'研究框架/sharadar_adapter.py','DO_NOT_DIRECTLY_ALIAS_SOURCE_FACTORS','already-reviewed native fixedendpoint/clock/rights guard patterns or separatelydeclaredpureprice ratio case','mom12m requiresall12endpointprices andcloseadj; not OSAPsourceNULLzero+insertedgap rules orJKPRI construction'),
 item('legacyA closeprice helper',P/'A_指标数据映射/next_batch_numeric_v1/calculator.py','REFERENCE_ONLY_NOT_IDENTICAL_FINAL_OPERATOR','existing perfieldmask/present/availability andmonthlyquality scaffolding','strictallrowsHigh52,lastgridprice,21dailyreturnstd anduniformcloseadj do notmatchnewpartialmonthsourceHigh52/JKPmonthblocks; it is frozenoldprojectversion'),
 item('nominalprice scopedadapter',PAR/'A_剩余18与非close接口_v6/prc_adapter.py','REUSE_PATTERN_NOT_EXISTING_ID_PERMISSION','role/source/version pin beforedecode andseparatecloseunadj mask832 pattern','adapterexactsourceJKP153:prc only; deniesOSAPPrice/FirmAgeMom withoutnewrootapproveddelta'),
 item('OSAP calendar lag primitive',BOARD/'数据备份/OSAP_2026.10/公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode/utils/stata_replication.py','SOURCE_REFERENCE_REUSE_IF_VERSION_AND_CONVENTION_BOUND','calendar insertion +observedmarker semantics; finite source lag lists','do notreplacewithobservedrow shift orfillall inserted NULL0; Acanuseboundedmonthindex ratherthanrebuildframework')]
(H/'reuse_inventory.json').write_text(json.dumps({'components':reuse,'actual_component_calls_thisreview':0,'oldframework_or_source_modules_executed':False},ensure_ascii=False,indent=2)+'\n')
scenarios=[{'case':'observed sourceP NULL lastrow afterearlierfinite inmonth','prerequisite':'sourceNULL confirmed; parse/domain/unit/key/clock valid, no unknownquality','expected_consumer':'SOURCE_NULL_SKIP; preserve observed row, use withinmonth lastnonnull andmax; no prior-month fallback'}, {'case':'all current observedP sourceNULL','expected_consumer':'MISSING_CURRENT_P; distinctfromabsentcurrentmonth'}, {'case':'no current observed source rows but virtualgrid present','expected_consumer':'NO_CURRENT_SOURCE_MONTH; do notinvent source observation'}, {'case':'P NULL with parse/domainbad orunknown provenance','expected_consumer':'BAD_QUALITY_HOLD or UNKNOWN_CAUSE_HOLD, not SOURCE_NULL_SKIP'}, {'case':'validP butunit/time/native/dateinvalid','expected_consumer':'retain existing HOLD; never clear776allbits'}]
(H/'High52_consumer_boundary_recommendation.json').write_text(json.dumps({'related_root_issue':'QR-HIGH52-OBSERVED-MISSING-P-CONSUMER-001','status':'READ_ONLY_RECOMMENDATION_NOT_IMPLEMENTED_OR_NUMERICALLY_TESTED','current3signedcases_affected':False,'minimal_typed_interface':['value_state FINITE_P/SOURCE_NULL_SKIP/BAD_QUALITY_HOLD/UNKNOWN_CAUSE_HOLD','source_missing_kind andevidence sourcephysicalordinal','unit_identity_clock_ready separatefromPfinite','source_observation_present independentofP NULL'],'unknown_but_important':'single legacyfield_issue_mask closebit alone maycombine nativeNULL/parse/domain causes; do notinfer SOURCE_NULL merely from PythonNone. Reuseexisting globalquality/error sidecar orrequestonlyaffectedordinal/sourcefield proof under A/rootreadscope if needed. No rawre-readbyC.','scenarios_for_A_future_integration':scenarios,'not_a_fixture_execution':True},ensure_ascii=False,indent=2)+'\n')
# Clarify special monthly cases without changing the frozen A registration.
x=json.loads((H/'reuse_review66.json').read_text())
for r in x['records']:
 if r['source_id']=='OSAP:2026.10:MRreversal':r['specific_missing_rule']='source stores ret_orig_missing beforefill0 and restoresNULL whenall6 lag13..18 originallymissing; cannot reconstruct aftercoalesce'
 r['read_depth']='focusedsemanticreview of highlightedcode/helperchain; shared source-formula/register metadata forotherIDs, not independentnumericalorforensic proof ofall66'
(H/'reuse_review66.json').write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
find=json.loads((H/'findings.json').read_text());groupcounts=x['counts_by_A_staging_group'];inputs=json.loads((H/'input_bindings.json').read_text());drift=[]
for name,b in inputs['bindings'].items():
 if ref(Path(name))!=b:drift.append(name)
assert not drift
(H/'readback_checks.json').write_text(json.dumps({'status':'PASS_REVIEW_ARTIFACT_STRUCTURE_AND_READ_SOURCE_BINDINGS','source_IDs':66,'unique_IDs':66,'A_three_plans_same_ID_set':True,'A_group_counts':groupcounts,'finding_count':len(find['findings']),'bound_read_files':len(inputs['bindings']),'afterread_source_drift':drift,'price_or_rawsource_RGreads':0,'numeric_experiments':0,'source_code_imports':0,'review_NOT_numeric_acceptance':True},ensure_ascii=False,indent=2)+'\n')
summary={'status':'PASS_READ_ONLY_REVIEW_SCOPE_WITH_LOCAL_ACTION_ITEMS','scope_IDs':66,'A_staging_groups':groupcounts,'findings':10,'High52_current3cases_signed_root_only':True,'High52_consumer_NULL_issue_open_and_scoped':True,'new_raw_or_cache_body_reads':0,'numeric_experiments':0,'A_implementation_or_counts_modified':False,'C81_metadata_handoff_closed_by_root_receipt':str(BOARD/'中控/新中控接手_2026-12-01/C81统一调用元数据与精确收据交接中控验收_v1.json'),'next_owner':'A implementation/root scope decisions; C only review evidence'}
(H/'summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
OS=BOARD/'数据备份/OSAP_2026.10/公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode';JK=BOARD/'资料整理/全量因子指标目录_2026-12-01/literature/sources/jkp/src/jkp/data/aux_functions.py'
report=f'''# A剩66输入复用只读审查

当前结论：只读审查范围通过，存在10项局部输入/因果边界需由A/root在对应实现前关闭或明确版本。不是66项计算通过，也不变更A的实现/计数责任。审查集合与A的v7依赖表、输入计划及v8scope表完全相同：53个M1、6个M2、7个M3；M1是排程组标签，其中包含日度月桶MaxRet及点价Price，不能据标签统一成月收益算子。

稳定入口为summary.json；逐ID记录见reuse_review66.json，具体证据/范围/最小动作见findings.json，复用清单见reuse_inventory.json。所有A、原源程序、B/C旧冻包与正式状态均只读。未读任何新原始或行情缓存body/RG，未运行因子/人工数值实验/统计。读源27个OSAP脚本文本及JKP相关原函数/helper、配置、A程序/计划；其余ID按共同helper与已冻定义核依赖，不能称全66独立数值验证。

## 已确定的关键边界

1. **High52价格与月窗当前一致。** 原源[{OS/'Predictors/High52.py'}:44]({OS/'Predictors/High52.py'}:44)定义P=abs(prc)/cfacpr，按月max与lastnonnull，再取当月及前11个日历月max，允许缺月，不要求12个月都有值。A当前绑定stocks.close为已调整P，不取stocks.high、不再除cfacpr；三证券案例已有独立根收据。本审查不重算，也不把固定快照与原CRSP逐点完全相同当作已证。

2. **High52消费者NULL边界保持open。** A[{PAR/'A_市场66与月窗组件_v8/run_high52.py'}:23]({PAR/'A_市场66与月窗组件_v8/run_high52.py'}:23)按fieldmask把observed close缺失整case hold，组件支持None跳缺却不能证明consumer集成。按已有QR-HIGH52-OBSERVED-MISSING-P-CONSUMER-001区分sourceNULL与坏/未知质量，只让有来源依据的合法NULL进入lastnonnull/max，不全局清mask、不把未知价值当0。当前3个全有效P案例不受影响。建议接口及未执行测试场景见High52_consumer_boundary_recommendation.json。

3. **JKP market筛选在算子之前。** [{JK}:7678]({JK}:7678)先join日因子并删mktrf缺失，随后ret_lag_dif>14置空；[{JK}:9178]({JK}:9178)对return/price相关stat又先筛ret_exc和source条件zero_obs；组内计数后才rmax或prc_to_high。HL路线[{JK}:8051]({JK}:8051)另先筛mkt_vw_exc。没有回归项也不等于不需要该日期有效mask。只需coverage时可绑定已证市场日期mask，不强求无用因子数值；但RF有效日期不能自动当mktrf非空。source_crsp标志与Sharadar角色需明确项目规则，不能伪造来源。

4. **名称21d/252d不等固定21/252行。** JKP gen_aux_windows将后缀映射为1/6/12/60日历月；prc_to_high的12月桶还要求120个有效价格及非常数，rmax的月桶先要求15个ret_exc、rawret std>1e-6且零收益占比<0.9；ami为6月桶min60。OSAP ReturnSkew按observed行总数>=15，null收益不计入偏度，却计ndays；不能拿虚拟sessiongrid或另一个源的Nvalid代替。

5. **VolumeTrend是两个不同窗口再全样本trim。** [{OS/'Predictors/VolumeTrend.py'}:51]({OS/'Predictors/VolumeTrend.py'}:51)在原月行序列上rollingOLS60、min30、null_drop、真实月serial作x；随后asrol补月后均量60calendar槽/min30。遇缺月时两集合可不同，不能统一成60天或强制完整60月。[winsor2]({OS/'utils/winsor2.py'}:122)的by=None对全部日期求1/99分位，早期删留受未来观察影响。保留未trim因果滚动核心，原trim仅作ex-post source诊断；后续因果阈值方案需A/root新版本，不在本轮擅改定义。

6. **FirmAgeMom的已生效预筛不能漏。** [{OS/'Predictors/FirmAgeMom.py'}:43]({OS/'Predictors/FirmAgeMom.py'}:43)对源名义abs(prc)>=5或合法sourceNULL、观测age>=12先筛，然后才建lag1..5和当月年龄qcut。当前计划未列该名义价格字段，应在执行合同追加closeunadj候选角色/原NULL状态与顺序。不是把splitclose阈值5或portfolio阶段筛选无声替代。

7. **月收益helper不能靠端点名字合并。** OSAP existing-row NULL先填0，再补日历缺月；插入缺月仍是NULL。JKP构造RI时coalesce0先于ret_miss遮罩，并另要求count>j及lag_i ret_x有效。JKP季节性普通加法+固定分母与OSAP skip缺项平均不同；MRreversal还保存原NULL标志并在全部6 lag原缺时恢复NULL。RI(t-i)/RI(t-j)只在源RI一致时等价于lag i..j-1收益；例如JKPret_12_7是5段，不能直接当OSAPIntMom lag7..12六段。

8. **完整横截面与市场聚合要先定输入总体。** MomRev/MomVol/FirmAgeMom的qcut duplicates=drop不等平均并列rank映射分组，不能用3-ID缓存证明全池合成。BetaTailRisk按整月证券×日观察lower5%生成阈值及log比值，最后才在回归输出筛shrcd；不能先用最终输出池替代宽市场输入，也不能把日分位/三证券/单股票回报叫市场因子。120行月回归min72，2020-only缓存不足；若选择Nasdaq项目市场总体要独立命名与冻结，不冒称原源总体一致。

9. **价格/volume与年龄角色不能自动沿用。** JKP prc_adj在CRSP分支使用prc/adjfct且adjfct来自cfacshr，当前候选closeadj需与该子表达式单独核对，不能凭字段名把总收益价格当已调整P。旧JKPprc scopedadapter只能用于其已授权ID，不能直接放行OSAPPrice/FirmAgeMom。月量sum还须说明数据完整性、名义美元量的价×股数单位及历史NASDAQ量修正规则。OSAP FirmAge是月行计数，JKPage聚合issuer来源最早观察，都不是缓存首日或IPO；1997-12一行cache左边界和全虚拟padding不可算作真实年龄/长期warmup。可用明示native observed-age项目用途，不为其他因子追加无关身份考古。

10. **HL源有完整预处理链。** OSAP SAS保留/替换历史range、零量/BA报价筛选、overnight修正、range>8及月N1>=12；JKP在marketmask后亦有forward-only range修补和priorclose处理，月count严格>__min_obs。只复用beta/gamma短公式不能冒称完整来源。provider缺BA标志时局部声明角色缺口或项目版本，不伪造CRSP标志，不扩大成全OHLCV不可用。

## 可直接复用与最小补充

复用已验calendar/native/unit/field-purpose/assumedclock、v8 High52纯月算子、历史资格query、RFReader+已批准的completed-period timegate、可对有限成对calendar-time数据使用的居中协方差/方差纯核。source角色、minobs、数据总体和当前source窗口要逐项绑定，不能直接套旧strict closeadj ratio、TA固定行斜率、稳定RSQR的R²返回值或C横截面rank代替qcut。

full2020缓存提供253session/全namespace观察，可支持已有字段的有界当前月/部分短月窗口；fixed3长日历与831条月指针不等277个真实月观测，不等monthlyret/volume值。长5–20年收益/age/72月尾beta及原市场覆盖缺口按真正支持范围分批申请，不因名称长窗就重扫所有源。未知权利不填0；C未来财富标签及其有效掩码不能用来制造历史feature ret或事前样本选择。

建议A下一执行顺序：先在已授权case基础保留High52数值签收并修sourceNULL消费者分流；并行收齐month-row/missing-kind/角色契约，按原helper生成可验证月原料；对涉及JKP先补factor日期coverage/RF/过滤helper；最后在正确总体和足够prefix上接qcut、tail/OLS及HL完整链。VolumeTrend源全样本trim单独标ex-post，因果应用留给正式版本决定。A继续拥有66实现与计数，本审查不增候选、不授权取数或效果研究。

## C81收口

C81只解析合同的唯一有效v2.1入口及81/489绑定已由根[C81统一调用元数据与精确收据交接中控验收_v1.json]({BOARD/'中控/新中控接手_2026-12-01/C81统一调用元数据与精确收据交接中控验收_v1.json'})签收。旧v1/v2/八式包字节不改；关闭的29个receipt泛指与8式oracle遗留文字问题不再作为未完成项。这里没有重新计算任何C81数值。
'''
(H/'审查说明.md').write_text(report)
files={str(p.relative_to(H)):ref(p)for p in sorted(H.rglob('*'))if p.is_file()and p.name!='delivery_manifest.json'and'__pycache__'not in p.parts};(H/'delivery_manifest.json').write_text(json.dumps({'status':summary['status'],'at_utc':datetime.now(timezone.utc).isoformat(),'files':files,'not_numeric_acceptance':True,'frozen':True},ensure_ascii=False,indent=2)+'\n');print(summary);print('files',len(files),'manifestSHA',ref(H/'delivery_manifest.json')['sha256'])
