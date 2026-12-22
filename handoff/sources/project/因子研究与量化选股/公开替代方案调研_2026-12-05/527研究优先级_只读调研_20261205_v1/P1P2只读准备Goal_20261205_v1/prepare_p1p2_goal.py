"""Prepare 93 research decisions from existing evidence. Never execute factor code."""
import collections,csv,hashlib,json
from datetime import datetime,timezone
from pathlib import Path

H=Path(__file__).resolve().parent.parent
R=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
C=R/'中控/新中控接手_2026-12-01'
O=H/'P1P2只读准备Goal_20261205_v1';O.mkdir(exist_ok=True)
cache={};pins={}
def read(p):
    p=Path(p)
    if p not in cache:
        raw=p.read_bytes();cache[p]=json.loads(raw)
        pins[str(p)]={'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest(),'mtime_ns':p.stat().st_mtime_ns}
    return cache[p]

allrows=read(H/'527项完整证据.json')
selected=[r for r in allrows if r['研究优先级']in ['P1','P2']]
p1_csv=H/'12代表指标只读盘点_20261205_v1/12项代表指标盘点.csv'
p1={r['定义ID']:r for r in csv.DictReader(p1_csv.open(encoding='utf-8-sig'))}
p1_evidence=read(H/'12代表指标只读盘点_20261205_v1/盘点证据.json')
progress_path=C/'阶段进度百分比_当前.json';progress=read(progress_path)
assert progress['MONTH61_formal_axis_current']['accepted_bucket_years']==p1_evidence['monthly']['union']
assert set(progress['FISCAL162_formal_axis_current']['accepted_periods'])==set(p1_evidence['fiscal']['accepted_periods'])
axes={
 'OSAP:2026.10:BetaTailRisk':'OTHER39_BetaTailRisk_formal_axis_current',
 'OSAP:2026.10:FirmAge':'OTHER39_FirmAge_formal_axis_current',
 'OSAP:2026.10:FirmAgeMom':'OTHER39_FirmAgeMom_formal_state_axis_current',
 'OSAP:2026.10:MeanRankRevGrowth':'OTHER39_History2_formal_state_axis_current',
 'OSAP:2026.10:RDAbility':'OTHER39_History2_formal_state_axis_current',
 'OSAP:2026.10:MomRev':'OTHER39_MomRev_formal_state_axis_current',
 'OSAP:2026.10:MomVol':'OTHER39_MomVol_formal_state_axis_current'}
zero_numeric={'OSAP:2026.10:FirmAgeMom','OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:MomRev','OSAP:2026.10:MomVol'}
receipt_status={}
for key in set(axes.values())|{'PRICE265_six_date_calibration_current'}:
    a=progress[key]
    path=a.get('receipt')or a.get('latest_receipt')or a.get('accepted_task',{}).get('evidence',{}).get('path')
    receipt_status[key]={'path':path,'status':read(path).get('status'),'kind':'existing acceptance record read, not revalidation'}
rows=[]
for item in selected:
    sid=item['定义ID'];family=item['项目分支'];public=item['来源']=='OSAP'and '实际字段'in item['现成逐股值']
    r={'优先级':item['研究优先级'],'指标名字':item['中文说明'],'定义ID':sid,
       '用途或研究主题':item['原文名称'] or item['中文说明'],'项目分支':family,
       '已有本地正式结果':'','已生成待验收':'本轮未重新枚举所有未入账产物，不作完成认定',
       '已有数值的边界':'','现成组合结果':item['现成组合结果'],'现成逐股数据':item['现成逐股值'],
       '处理结论':'','主要缺口':'','下一步':'','需要重新计算吗':'当前不计算；已通过部分不重复算',
       '研究时期':'五年不是上限；沿用所需历史及预热，执行前明确时期',
       '本项目有效性':'未检验，当前不启动','来源证据':item['公式或定义证据URL'],
       '外部结果入口':item['现成结果证据URL'],'逐股入口':item['逐股数据入口URL'],
       '本地证据定位':'','证据复用说明':'复用既有官方字段/发布清单；本轮不重复联网或读取历史面板',
       '只读准备状态':'已形成处理结论；所列未知保持未验证'}
    if sid in p1:
        prior=p1[sid]
        r['已有本地正式结果']=prior['本地已经完成'];r['已生成待验收']=prior['已生成但未正式验收']
        r['证据复用说明']+='；直接复用P1十二项盘点，不再读取分区或扫描正式验收日志'
    if family=='FISCAL162':
        r['已有本地正式结果']=r['已有本地正式结果']or'正式财报162项整批：2010年1月—2017年3月及2020年12月，共88个月'
        r['已生成待验收']='整批2017年4—5月已生成，未列入88个月正式通过；不重算或冒充已验收'
        r['已有数值的边界']='整批结构与预定样本验收；可能有HELD/NULL，未逐项统计全部有效数值；严格历史可用时点未全验'
        r['本地证据定位']=str(progress_path)+'#FISCAL162_formal_axis_current；'+str(C/'自动财报162阶段验收索引_v1.json')
    elif family in ['MONTH56','REFERENCE5']:
        r['已有本地正式结果']=r['已有本地正式结果']or'同一61项月度任务：2010—2025部分股票分组年度正式通过，共640/1024组年度'
        r['已有数值的边界']='分组年度覆盖，不是逐股有效率；2021—2023各37/64组、2024年36/64组、2025年35/64组；包含HELD/NULL'
        r['本地证据定位']=str(H/'12代表指标只读盘点_20261205_v1/盘点证据.json')+'#monthly；'+str(progress_path)+'#MONTH61_formal_axis_current'
    elif family=='PRICE265':
        r['已有本地正式结果']='265项技术分支已有六个日期、两个股票分组的限定校准，包含本项；不能视为全历史'
        r['已有数值的边界']='六日两组结构与预定代表样本通过，不代表本项每个数值独立复算；本项全历史已验覆盖未有可直接复用的逐项汇总，本轮保持未知'
        r['本地证据定位']=str(progress_path)+'#PRICE265_six_date_calibration_current；'+receipt_status['PRICE265_six_date_calibration_current']['path']
    else:
        key=axes[sid];a=progress[key];r['已有本地正式结果']='2010—2025共192个月的项目版本记录已验收'
        r['本地证据定位']=str(progress_path)+'#'+key+'；'+receipt_status[key]['path']
        if sid.endswith('MeanRankRevGrowth')or sid.endswith('RDAbility'):states=a['states'][sid]
        else:states=a.get('states',{})
        r['已有数值的边界']='已有状态计数：'+json.dumps(states,ensure_ascii=False,separators=(',',':'))+'；状态覆盖不是可用值覆盖或有效性'
    if sid in zero_numeric:
        r['处理结论']='暂缓：已有状态结果，尚无该已验版本的可用数值'
        r['主要缺口']='完整参考池或形成规则未解决；已有整期输出为HELD/NULL，不能填0或拿子池替代；外部作者版亦未核等价'
        r['下一步']='先审阅参考池、资格和作者版差异；记录所需决策，在未解决前不重复生产相同状态结果'
    elif sid=='OSAP:2026.10:RDAbility':
        r['处理结论']='暂缓：有少量数值，但完整参考池与适用性未确认'
        r['主要缺口']='已有6713条FINITE，其余大量HELD/NULL；不能解释为完整可用因子；回归、参考池、作者版和时点未验'
        r['下一步']='优先查清参考池与历史回归定义，保留已有数值；再决定采用作者版或补缺口'
    elif sid in ['OSAP:2026.10:FirmAge','OSAP:2026.10:BetaTailRisk']:
        r['处理结论']='优先复用已完成项目版，先审阅适用边界'
        r['主要缺口']=('当前是供应商观察月龄，不等于IPO年龄或发行人成立年龄'if sid.endswith('FirmAge')else'当前是质量条件下的项目尾部贝塔，保留不足样本状态')+'；与作者版等价及严格历史时点未验；有效性未检验'
        r['下一步']='先明确采用本地项目版还是作者版；本地既有全历史结果保留，不重复算'
    elif family=='PRICE265':
        r['处理结论']='先明确使用规则，再核本项历史缺口'
        r['主要缺口']='没有已核现成逐股面板；本项全历史覆盖未明确；需固定尺度、方向、持有期、种子与缺值规则'
        if sid=='QLIB::BETA':r['主要缺口']+='；BETA5为价格斜率比，非市场贝塔'
        if sid in ['TALIB::STDDEV','TALIB::OBV']:r['主要缺口']+='；原值尺度不能直接按越大越好跨股排名'
        r['下一步']='先用既有定义和来源明确选股或风险用途，未来补算前再核逐项已有分区；不用重新写算法'
    elif public:
        r['处理结论']='优先核现成逐股值，复用本地已通过部分'
        r['主要缺口']='作者公开值的证券月份、缺失、身份映射与项目版本等价未验；本地历史尚有缺口；有效性未检验'
        if family=='FISCAL162':r['主要缺口']+='；财报可用时点及修订口径需核'
        r['下一步']='列清作者版与本地版差异，再决定用哪版；采用前只补必要覆盖证据，不重新计算已有结果'
    else:
        r['处理结论']='先核授权数据是否可取，保留本地已通过部分'
        access='WRDS及CRSP/Compustat用户权限'if item['来源'].startswith('JKP')else'OpenAP官方所需WRDS权限；该项不在公开逐股面板'
        r['主要缺口']=access+'、实际字段和日期覆盖未验；本地历史有缺口；作者版与项目版不保证等价'
        r['下一步']='先确认现有合规访问入口；无可用权限则标缺口、不购买或换账号；未来仅补本地未覆盖部分'
    rows.append(r)

assert len(rows)==93 and len({r['定义ID']for r in rows})==93
assert collections.Counter(r['优先级']for r in rows)=={'P1':12,'P2':81}
assert all(r['已有本地正式结果']and r['处理结论']and r['主要缺口']and r['下一步']and r['本地证据定位']for r in rows)
assert {r['定义ID']for r in rows if r['优先级']=='P1'}==set(p1)
result_counts=dict(collections.Counter(r['处理结论']for r in rows))
family_counts=dict(collections.Counter(r['项目分支']for r in rows))
public_stock=sum('实际字段'in r['现成逐股数据']for r in rows)
auth_stock=sum(r['定义ID'].startswith('JKP153:')or (r['定义ID'].startswith('OSAP:')and '实际字段'not in r['现成逐股数据'])for r in rows)
with (O/'P1_P2逐项只读准备表.csv').open('w',encoding='utf-8-sig',newline='')as f:
    w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
(O/'P1_P2完整准备证据.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2))
summary={'scope':'P1/P2 only','counts':{'P1':12,'P2':81,'total':93},'family_counts':family_counts,
 'decision_counts':result_counts,'external_portfolio_candidates':93-10,'public_stock_field_candidates':public_stock,
 'authorized_stock_candidates':auth_stock,'local_tool_candidates':10,'zero_numeric_state_only_sources':sorted(zero_numeric),
 'scope_excluded':['P3','P4'],'source_progress_timestamp':progress.get('at'),'scope_period':'history beyond five years allowed; no efficacy started'}
(O/'SUMMARY.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2))
decision_lines='\n'.join(f'| {k} | {v} |'for k,v in result_counts.items())
special='\n'.join('| '+r['指标名字']+' | '+r['处理结论']+' | '+r['主要缺口']+' |'for r in rows if r['定义ID']in axes)
report=f'''# P1与P2只读准备：93项

2026年12月5日。P1共12项、P2共81项，均已形成逐项处理结论。P3、P4不在本轮范围。已知结果直接复用；未确认内容保留为缺口，未启动计算或有效性检验。

## 先看结论

93项中，{public_stock}项有已核公开逐股字段，{auth_stock}项有需核WRDS权限的逐股数据候选，10项有成熟计算工具但未核得可直接采用的逐股结果。前三类按原始来源互斥，不代表已验证可直接替换数量。

83项有外部公开组合结果证据，可供研究顺序参考。所有93项都还没有本项目有效性结论。P1是先研究谁，不是已筛出的有效因子。

| 处理结论 | 项数 |
| --- | ---: |
{decision_lines}

## 已有本地结果

- 42项财报指标属于同一162项任务，正式通过2010年1月—2017年3月及2020年12月，共88个月。2017年4—5月已生成待正式验收。沿用P1盘点，不重新扫输出。
- 34项月度指标属于同一61项任务，已有640/1024个股票分组年度正式通过。覆盖从2010到2025；分组覆盖不等于每股有效值覆盖。
- 7项特殊指标各自使用已有正式记录，见下表；不得把192个月的状态输出当192个月可用数值。
- 10项技术代表已有六个日期、两个分组的限定校准。全历史逐指标覆盖没有可直接复用的完整汇总，保持未知；本轮不扫描海量技术分区来补这个未知，也不重算。

| 特殊指标 | 本轮处理 | 主要边界 |
| --- | --- | --- |
{special}

## 后续按什么顺序

1. 优先审阅2项已完成项目版的适用边界，直接保留已有结果。
2. 对有公开逐股字段的候选，先明确采用作者版还是本地版，再补具体覆盖证据。字段存在不等于全部股票月份都有值。
3. 对授权库候选，先核现有WRDS及基础库权限；当前没有核到可用账号，不登录、购买或切换账号。
4. 技术代表先明确用途和使用规则；需要补算时再做必要的逐项已有分区盘点。
5. 4项只有HELD/NULL输出及1项参考池未确认的指标，先解决定义和参考池；不重复生产相同缺失结果。

历史可按验证需要超出五年。尚未启动下载面板、计算、重新独立检查、标签生成、收益筛选或回测。未来是否采用新数据版本、如何检验及启动范围仍须明确，不把准备完成当执行授权。

## 本轮如何避免重复

- 直接继承527项表的官方字段、发布清单和文献证据，没有再次联网搜索、下载元数据或获取历史面板。
- P1的12项盘点和月度640组年度、财报88个月直接继承；不重读验收日志、不重读Parquet分区、不重算哈希或数值。
- 对P2只补其余分支的正式进度和7份独立接受记录，按路径缓存共享读取，同一脚本内一个文件只读一次。
- 不修改原证据表、P1盘点、主数据、正式台账或另一对话正在编写的手册。新增文件只在本目录。

## 仍未验证

逐股有限值完整覆盖、历史时点严格正确、作者版数值等价、WRDS用户权限、技术逐项全历史覆盖、全部93项有效性均未验证。只读准备完成表示每项都有有据或明确未知的处理安排，不表示这些缺口已经解决。

## 文件

- [93项逐项表](P1_P2逐项只读准备表.csv)：名字、已有结果、现成数据、缺口、处理结论、下一步及证据。
- [完整证据](P1_P2完整准备证据.json)。
- [检查和恢复点](GOAL_CHECKPOINT.json)。
- [操作去重记录](OPERATIONS.json)。
'''
(O/'P1_P2只读准备说明.md').write_text(report)
operations=[
 {'key':'reuse:527-public-evidence-v1','action':'直接继承93项既有官方元数据、字段及组合发布证据','source':str(H/'527项完整证据.json'),'repeated_network_calls':0},
 {'key':'reuse:P1-local-inventory-v1','action':'继承P1盘点及月度、财报共享覆盖，不再扫描日志或分区','source':str(H/'12代表指标只读盘点_20261205_v1/盘点证据.json'),'new_partition_reads':0},
 {'key':'read:P2-special-acceptance','action':'补读特殊分支接受记录及技术校准记录，不读取大结果体','sources':receipt_status,'factor_computation':False},
 {'key':'write:P1P2-decisions-v1','action':'为93项逐项形成处理结论与显式未知','output':str(O/'P1_P2逐项只读准备表.csv')},
 {'key':'verify:93-metadata-membership','action':'核93个ID、12/81计数、P1继承和必填字段；不是生产验收','result':'passed'}]
(O/'OPERATIONS.json').write_text(json.dumps({'operations':operations,'new_research_computation':0,'new_market_data_download':0,'scope':'P1/P2 readonly preparation'},ensure_ascii=False,indent=2))
unchanged=all(Path(p).stat().st_mtime_ns==v['mtime_ns']and Path(p).stat().st_size==v['bytes']for p,v in pins.items())
assert unchanged
checkpoint={'status':'READONLY_PREPARATION_COMPLETE_WITH_EXPLICIT_UNKNOWNS','counts':{'P1':12,'P2':81,'total':93},
 'source_pins':pins,'source_metadata_stable_during_build':unchanged,'p1_reused':12,'p2_prepared':81,
 'checks':{'unique93':True,'exact_P1_P2_membership':{r['定义ID']for r in rows}=={r['定义ID']for r in selected},
 'p1_inherited':True,'all_decisions_gaps_nextsteps_present':True,'P3_P4_excluded':True,
 'zero_numeric_sources_not_marked_usable':all('暂缓'in r['处理结论']for r in rows if r['定义ID']in zero_numeric)},
 'not_executed':['factor calculations','full independent checks','labels','IC or grouped returns','backtests','account login','historical panel downloads'],
 'recovery':'If reopened, read this checkpoint and OPERATIONS first; only update evidence when a source changes or user authorizes a new scope. Do not rerun existing production or inventory.',
 'generated_at':datetime.now(timezone.utc).isoformat()}
(O/'GOAL_CHECKPOINT.json').write_text(json.dumps(checkpoint,ensure_ascii=False,indent=2))
print(json.dumps(summary,ensure_ascii=False,indent=2))
