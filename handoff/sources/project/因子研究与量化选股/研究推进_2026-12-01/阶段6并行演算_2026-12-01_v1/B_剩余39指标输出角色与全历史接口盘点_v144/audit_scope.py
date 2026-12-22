"""Inventory the 39 residual definitions from public specifications and controller receipts."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parent.parent/'中控'/'新中控接手_2026-12-01'
BASE={
 'b22':'B_横截面及参考上下文39统一接入_v22/bindings.json',
 'b39':'B_D46真实供给工厂_v39/active_factory_plan.json',
 'b47':'B_正式范围八类最小适配审计_v47/source_index527.json',
 'd46':'D_REAL统一计算入口_v46/catalog.json',
 'd62':'D_剩余39真实供给与共享读集_v62/run/source_roles_windows.json',
 'd62grid':'D_剩余39真实供给与共享读集_v62/run/grids_and_authority.json',
 'd67':'D_剩余39共享输入适配_v67/next_stage.json',
 'c47':'C_REAL动态截面34接入_v47/effective_interface.json',
 'a59':'A_正式样本网格与共享读集方案_v59/source_grid527.json',
 'c91':'C_全527正式生产范围盘点_v91/next_production_scope.json',
}
CTL_FILES={
 'scope':'正式样本计算范围_v1.json',
 'unify':'最终计算组合入口B46限定中控验收与采用_v1.json',
 'b39entry':'真实供给工厂B39代码协议限定中控验收_v1.json',
 'dyn':'统一REAL动态截面34限定中控验收_v1.json',
 'c47real':'动态截面34真实接入限定中控验收_v1.json',
 'age':'月龄FAM两项真实接入限定中控验收_v1.json',
 'history':'统一REAL历史两项更正结果限定中控验收_v1.json',
 'beta':'统一REAL尾部Beta限定中控验收_v1.json',
 'betamarket':'Beta完整参考域限定真实计算中控验收_v1.json',
 'd53':'D53动态月龄36独立中控验收_v1.json',
 'c68':'C68历史Beta三项独立中控验收_v1.json',
 'd66':'D66完整资格名单中控独立限定验收_v1.json',
 'c86':'C86资格三态与月量模型时钟中控独立验收_v1.json',
 'd70':'D70行情原子与C86真实接入C87独验中控验收_v1.json',
 'd88':'D88双版本读账及唯一有限值中控限定验收_v1.json',
 'history_variants':'HISTORY2条件参考子池版本_事前配置_v2.json',
 'daily2020':'C136_C137日资格2020完整年度中控限定验收_v1.json',
 'd62root':'D62剩余39数据角色与读集计划中控限定验收_v1.json',
}
GROUPS={
 'DYNAMIC34':dict(fixed='dyn',cross='d53',math='C47 native033_overlay.NativeRuntime → C38/C36 既有核；033 保留 exact O/C ratio rank 边界',
   route='D53 跨日期接口与 C86 三态资格/月量；D66/D70/D67 供给几何与行情原子',
   pending='逐日期逐节点完整参考、日/月目标 schedule、全期纵向质检和独立抽验'),
 'AGEFAM2':dict(fixed='age',cross='d53',math='A46 real_context.compute → A18 数学核；D53 修订过的 D39 月龄与 FAM 消费',
   route='原生月观察／名义月末价／指数收益、已观察月计数和 C86 资格',
   pending='逐月真实左截断与缺失证明、FAM 完整月池、逐日/逐月真实跨期绑定与独立抽验'),
 'HISTORY2':dict(fixed='history',cross='c68',math='现 B46 → B44 → 采用的 D5 history_facade / D43；计算复用 C68 时点修复、D38 和 D24，B45 恢复单位',
   route='D79/D82 历史 provider，D60/D51 native 申报选择，D88 条件与严格分支分开',
   pending='192 月逐节点 ARY 版本与完整 cohort 的资格、通知、实体币种、必要字段和时点证明；条件参考池保持具名'),
 'BETA1':dict(fixed='beta',cross='c68',math='D46 beta_facade / D39 → D28/D26 native_policy.beta_window；B46 保留原数学对象',
   route='原生市场行情尾部参考序列 + 目标证券月收益；D67/Beta provider，已验证时区转换',
   pending='2021–25 全原生命名空间覆盖和 202012/202101 接缝、逐月质量和尾部证明、全期跨点独立核验'),
}
MONTH={
 'MomRev':('极端动量反转指示','短端 t−1..t−5 月指数收益与远端 t−13..t−36 路径复合各作五分位；反向两极端输出 1/0，中间留空。',
           '同一决策月各腿完整合资格参考；按日期完整池形成分位，输出证券另筛。','binary indicator 数值 0/1，保留 NULL 与已登记单位。'),
 'MomVol':('高量动量分位序号','短端指数收益分十分位，保留近 6 月平均拆股成交量最高三分位；至少 5 月量、至少第 24 观察月。',
           '同一决策月完整参考池产生两条分位轴；输入未知/质量与输出资格分开。','dimensionless ordinal；统一固定交付使用 float64 表示序号。'),
 'FirmAge':('证券月观察年龄','累计截止当月的供应商观察月数，保留 1997-12-31 左截断、上下界和已知缺测。',
            '单一 native 类股的观察前缀；无需跨证券参考排名。','integer observed calendar-month counts；不是 IPO 或发行人成立年龄。'),
 'FirmAgeMom':('年轻组合的动量值','月龄≥12、当时名义端点价门槛 5，先在完整月池按观察月龄作五分位；最年轻组计算 lag 1..5 复合指数收益。',
               '完整日期化年龄/名义价参考池先成组；允许输出子集，保留已知缺测或非最年轻组的原状态。',
               '无量纲价格指数动量；年龄为整数，股价为当时每股 USD。'),
 'MeanRankRevGrowth':('历史收入增长均秩','当期合格 ARY 载体距报表月 6..17；分别取 t−12/24/36/48/60 的完整历史秩，原生 USD 收入与各节点 own t−12 分母；五秩按 5..1 /15。',
                     '每个历史月份 own as-of 且 lag.asof ≤ rank.asof；候选池与目标月输出证券分开。','ordinal weighted rank；中间量保留精确 Fraction，统一输出用 decimal80_text。'),
 'RDAbility':('历史研发能力回归斜率','新年报+6 月 cohort 对正研发/同报表原币收入强度先作三分位；顶端分组使用接受的 Decimal80 对数/OLS，最后 8 年位置至少 6 对并留 lag1..5 与连续年度规则。',
              '每个历史年报 cohort 的成员、6..17 月 carry、原币和通知边界独立；先成 cohort，后筛目标的可回归性。',
              'log-sales-growth per log RD-intensity slope，Decimal80。'),
 'BetaTailRisk':('市场下尾风险暴露','完整原生市场同月的合格日简单收益取含并列的下 5% 阈值，按 V2 品质规则计算 mean log(r/cutoff)；目标先取最后 120 个观察月行，再筛至少 72 对作含截距 OLS。',
                 '原生市场下尾参考域独立于历史 Nasdaq 普通股输出域；无 FF3/RF 数值或布尔依赖。',
                 '无量纲回归斜率 float64；市场阈值、参考序列与配对证据不另计因子。'),
}


def need(test,why):
    if not test:raise ValueError(why)


def numeric_nodes(obj):
    if isinstance(obj,dict):
        if obj.get('kind')=='call':yield obj.get('name')
        for x in obj.values():yield from numeric_nodes(x)
    elif isinstance(obj,list):
        for x in obj:yield from numeric_nodes(x)


def main():
    pins={}
    def read(base,items):
        out={}
        for key,name in items.items():
            p=base/name
            need(p.suffix=='.json' and p.resolve()==p,'PURE_CONTROL_METADATA_PATH')
            raw=p.read_bytes()
            pins[key]=dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
            out[key]=json.loads(raw)
        return out
    p=read(NUM,BASE)
    c=read(CTL,CTL_FILES)
    def save(name,obj):
        f=HERE/name
        b=(json.dumps(obj,ensure_ascii=False,indent=2)+'\n').encode()
        with f.open('xb') as h:h.write(b)
        return dict(path=str(f),bytes=len(b),sha256=sha256(b).hexdigest())

    full={r['source_id']:r for r in p['a59']['rows']}
    cats=p['d46']['records']
    tree={r['source_id']:r for r in p['b47']['rows']}
    residual={r['source_id']:r for r in p['d62']}
    b22=p['b22']['records']
    cs={k for k,r in b22.items() if r['group']=='CS34'}
    rf={k for k,r in b22.items() if r['group']=='RF5'}
    counts=Counter(r['calculation_grid'] for r in full.values())
    waves={k:{r['source_id'] for r in cats.values() if r['batch_id']==k} for k in p['d46']['batches']}
    excluded=waves['PRICE265']|waves['MONTH56']|waves['REFERENCE5']|waves['FISCAL162']
    official=c['scope']['calculation_grids']
    need(len(full)==len(cats)==len(tree)==527 and set(full)==set(cats)==set(tree)
         and counts==p['a59']['grid_counts']==p['c91']['project_target']['source_counts']
         and counts=={'DAILY_SESSION':official['daily_sources'],'MONTHLY_DECISION':official['monthly_sources']}
         and len(excluded)==488 and set(residual)==set(full)-excluded and len(residual)==39
         and cs==waves['DYNAMIC34']==set(p['c47']['sources']) and rf==waves['REFERENCE5']
         and set(residual)-cs==waves['AGEFAM2']|waves['HISTORY2']|waves['BETA1']
         and p['b47']['skip6']==p['a59']['skip6']==p['b39']['skip6'] and len(p['b47']['skip6'])==6
         and all(x not in full for x in p['b47']['skip6']),'EXACT_FORMAL_SOURCE_AND_GRID_RECONCILIATION')
    need(len(cs)==34 and len(rf)==5 and cs.isdisjoint(rf)
         and p['d62grid']['formal_output_grids']=={'daily_sources':32,'monthly_sources':7}
         and c['unify']['status']=='ACCEPTED_AND_DESIGNATED_CURRENT_REUSABLE_COMPUTATION_ENTRY_FIXED_SCOPE',
         'EXACT_B22_OVERLAP_AND_CURRENT_UNIFIED_ENTRY')
    records=[]
    for sid,spec in residual.items():
        family=spec['family']; g=full[sid];cat=cats[sid]; group=GROUPS[family]
        need(family==g['family']==tree[sid]['family']==cat['batch_id'] and len(cat['components'])==1,
             'EXACT_SOURCE_FAMILY_AND_SCALAR_SELECTOR: '+sid)
        ef=p['c47']['sources'].get(sid)
        if g['calculation_grid']=='DAILY_SESSION':
            need(spec['formal_output_grid']=='DAILY' and sid in cs and b22[sid]['dto_family']=='CS_DAILY',
                 'FORMAL_DAILY_NATIVE_ROLE')
            raw=ef['source']['exact_formula'];calls=set(numeric_nodes(raw['expression_tree']))
            cross=bool(calls&{'rank','scale'})
            kind='日频横截面与时序混合' if cross else '日频单证券时序或价量变换'
            math=raw['own_notation']
            domain=('每个实际 rank/scale 节点使用该历史会话完整已知资格参考；目标证券另行输出。'
                    if cross else '算式本身不需要横截面排名；共享日度批次按独立输出资格取目标。')
            unit='B22 协议单位为 dimensionless；统一固定交付未单证经济单位。'
            if sid.endswith(':023'):unit+='表达式非零分支为拆股高价差，正式单位字段须单验，保持现有登记值。'
        else:
            need(spec['formal_output_grid']=='MONTHLY' and g['calculation_grid']=='MONTHLY_DECISION',
                 'FORMAL_MONTHLY_NATIVE_ROLE')
            kind,math,domain,unit=MONTH[sid.split(':')[-1]];calls=set()
        records.append(dict(source_id=sid,family=family,indicator_type=kind,
            formal_calc_grid=g['calculation_grid'],input_frequency=g['input_frequency'],
            source_input_roles=spec['roles'],fields_or_roles=spec.get('files_or_fields',g['fields_or_roles']),
            effective_required_fields=None if ef is None else ef['source']['required_fields'],
            source_version=cat['source_version'],project_version=cat['effective_project_version'],
            parameters=cat['parameters'],raw_kind_contract=cat['raw_kind_contract'],raw_field_selector=cat['component_schema']['field'],
            emitted_components=cat['components'],window=spec['window'],math=math,operator_nodes=sorted(calls),
            output_domain='历史 Nasdaq 普通股类股；按已授权输出日及类型化当期资格，输出原值与时点。',
            reference_domain_and_role=domain,unit=unit,
            fixed_real_native_entry=dict(path=cat['component_path'],entry=cat['effective_component_entry']),
            reused_math_path=group['math'],reused_supply_path=group['route'],
            fixed_real_evidence=pins[group['fixed']],crossdate_interface_evidence=pins[group['cross']],
            pending_full_history=group['pending'],score_effects_authorized=False))
    summary=Counter(x['formal_calc_grid'] for x in records)
    need(summary=={'DAILY_SESSION':32,'MONTHLY_DECISION':7} and len({x['source_id'] for x in records})==39,'EXACT_39')
    rd=save('sources39.json',dict(status='EXACT_RESIDUAL_39_SPECIFICATION_ONLY',records=records))
    c137=c['daily2020']
    strengths=dict(
      production_envelope=c['scope']['study_output_period'],formal_source_counts=dict(counts),
      base_denominator=533,skip6=p['b47']['skip6'],residual_counts=dict(summary),
      excluded_groups={k:len(waves[k]) for k in ('PRICE265','MONTH56','REFERENCE5','FISCAL162')},
      residual_groups={k:len(waves[k]) for k in GROUPS},
      B22_artificial_groups=dict(CS34=len(cs),RF5=len(rf)),
      daily_with_cross_sectional_operators=sum(1 for x in records if x['formal_calc_grid']=='DAILY_SESSION'
                                              and set(x['operator_nodes'])&{'rank','scale'}),
      latest_b46_scope=c['unify']['status'],
      fixed_scope={k:p['d62grid']['fixed_202012'][k]['rows'] for k in GROUPS},
      daily_2020_scope={k:c137[k] for k in ('observations','candidate_positions','counts','status')},
      daily_full_denominator=p['d62grid']['daily_output_denominator'],
      conditional_month_formula='7 × the 489677 monthly eligibility keys if the seven adoptions use this aligned output grid',
      conditional_month_key_count=p['d62grid']['monthly_output_denominator']['expected_component_keys'],
      latest_history_variants_receipt=c['d88']['states'],
      D66_D70_are_input_only=True,physical_actual_factor_reads=0,formula_calls=0,effect_calls=0)
    run=save('audit_summary.json',dict(status='B144_METADATA_CROSSCHECK_PASS',pid=os.getpid(),
     scope_strengths=strengths,source_matrix=rd,public_metadata_files=len(pins),
     public_metadata_bytes=sum(v['bytes'] for v in pins.values()),public_control_pins=pins))
    print(json.dumps(dict(summary=run,residual=dict(summary),source_rows=len(records),
       daily_cross_sectional=strengths['daily_with_cross_sectional_operators'],
       daily_single=32-strengths['daily_with_cross_sectional_operators'],
       public_control_bytes=sum(v['bytes'] for v in pins.values())),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
