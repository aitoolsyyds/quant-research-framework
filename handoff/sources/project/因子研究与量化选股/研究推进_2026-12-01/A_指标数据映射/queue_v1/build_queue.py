"""Register research work from the accepted matrix; never execute experiments."""
from pathlib import Path
import collections
import csv
import hashlib
import json
import re
import sys

OUT = Path(__file__).resolve().parent
SOURCE = OUT.parent / 'support_matrix.json'
VERSION = 'execution-queue-v1.0.0'
ACTIVE = {'可支持', '需适配'}


def text(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save(name, value):
    (OUT / name).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def walk(bindings):
    for binding in bindings:
        yield binding
        yield from walk(binding.get('derived_dependencies', []))


BATCHES = {
    'B00': ('首对框架正确性', 0, '仅Mom12m与AssetGrowth，沿用D任务验收；仅验证框架，不构成Goal完成'),
    'B10': ('简单量价与bar算子', 10, '少量简单公式、原料和首值可独立核算；分小批接入'),
    'B20': ('年度会计与估值', 20, '先固定ARY及公司/类股、市值、币种和公开时序'),
    'B30': ('复合量价与递推状态', 30, '多窗口、状态递推、形态确认与复杂日线表达式'),
    'B40': ('独立季度财报', 40, 'ARQ单季、YTD转季、同比和连续季度窗口'),
    'B50': ('行业及横截面依赖', 50, '行业有效期、横截面成员、分组或中性化'),
    'B60': ('事件、持股与另类依赖', 60, '公告、事件、持股申报或专门原料时序'),
    'B70': ('风险与基准回归', 70, '明确基准/RF、回归窗口与风险用途'),
    'B80': ('模型特征及组合分数', 80, '冻结训练目标与时间切分，先分量后融合/模型增量'),
    'H_DATA': ('缺核心数据隔离', 90, '逐项补原料或另立明确替代版本后再分流，不购买或自动采集'),
    'H_DEFINITION': ('定义待明确隔离', 91, '裁定本项参数/算子/模型，不为此全局重读论文'),
    'REFERENCE': ('非逐股待测信号归档', 92, '组合收益、工具、构造助手和未来训练目标分别保留用途'),
}


def classify(row):
    """Scheduling heuristics use actual dependencies; they grant no readiness."""
    sid, group = row['source_id'], row['source_group']
    category, kind = row['root_category'], row['indicator_type']
    fields = row['actual_table_fields']
    symbols = {b['input'] for b in walk(row['input_bindings'])}
    window = text(row['window_unit_notes'])
    formula = text(row['definition'])
    financial = any(f.startswith('fundamentals.') for f in fields)
    quarterly = any(re.search(r'(?:_QTR|_qtr|q$)', s) for s in symbols) or bool(re.search(r'季度|季报|quarter|qtrs', window, re.I))
    risk = '风险' in category or any(s in symbols for s in ['mktrf', 'mktrf_3l', 'rf', 'smb', 'hml', 'ret_exc', 'mktvol_252d', 'corr_1260d'])
    industry = any(s in symbols for s in ['g_industry', 'g_sector', 'g_subindustry', 'industry_returns', 'industry', 'sic', 'sicCRSP', 'NYSE_reference']) or bool(re.search(r'neutral|行业内|行业调整', formula, re.I))
    event = any(f.startswith(('holdings.', 'holdings_ticker.', 'insiders.', 'events.')) for f in fields) or category in {'事件与预期信息', '持股治理与公司关联', '期权与衍生信息', '研发、无形资产与另类信息'}
    model = group == 'QLIB' or any(s.startswith(('qmj_', 'mispricing_')) for s in symbols) or 'estimated_stock' in kind
    # Batches are dependency layers, not a requirement to finish every preceding
    # row. Independent branches can run once their own gates are accepted.
    if sid in {'OSAP:2026.10:Mom12m', 'OSAP:2026.10:AssetGrowth'}:
        batch, reason = 'B00', '已有首批支持包与D正确性任务；保留原任务归属，不重复开跑'
    elif risk:
        batch, reason = 'B70', '风险用途或实际依赖RF/市场/因子基准，须先配基准与回归合同'
    elif event:
        batch, reason = 'B60', '依赖事件、申报或专用数据，其可用时间不能用行情日期替代'
    elif industry:
        batch, reason = 'B50', '含行业分组/横截面资格依赖；历史分类和有效样本先固定'
    elif quarterly and financial:
        batch, reason = 'B40', '卡片窗口或具体字段要求独立季度，先接季度时序与流量口径'
    elif model:
        # CLOSE is a deliberate small feature-family acceptance case; other
        # Qlib features remain visible in the model-feature layer.
        batch, reason = ('B10', '仅close/Ref的首批特征族复用检查') if sid == 'QLIB::CLOSE' else ('B80', '模型输入族或融合分数，先核数值再评估单分量与组合增量')
    elif financial:
        batch, reason = 'B20', '财务或估值原料；从年度/TTM口径起步，具体dimension仍按卡片冻结'
    elif group == 'FORMULAIC101':
        batch, reason = 'B30', '多节点日线表达式，按原树处理窗口/秩/缺失，不按公式编号推断收益'
    elif group == 'TALIB':
        special = any(term in kind for term in ['状态', '形态', '周期', '滤波'])
        long_rule = len(formula) > 1800
        batch, reason = ('B30', '递推/形态/滤波状态或较长规则，需单独核首值与确认时间') if special or long_rule else ('B10', '仅bar输入的有界技术公式，先冻结输入与参数')
        if sid in {'TALIB::RSI', 'TALIB::SMA'}:
            batch, reason = 'B10', '少量单序列基线；参数、初始化与版本明确后可独立手算'
    else:
        batch, reason = 'B10', '当前依赖主要为历史量价/日期，先核窗口与收益端点'
    return batch, reason, {'financial': financial, 'quarterly': quarterly, 'risk': risk,
                           'industry': industry, 'event': event, 'model': model}


def frequencies(row, flags):
    group = row['source_group']
    if row['data_support_status'] == '非待测指标':
        return {f: {'suitability': '不作逐股信号排程', 'reason': '对象为组合收益/工具/助手/目标，按原对象用途处理'} for f in ['daily', 'weekly', 'monthly']}
    if group == 'FORMULAIC101':
        return {'daily': {'suitability': '条件适合', 'reason': '原卡日线定义；当前字段/算子门槛仍须通过'},
                'weekly': {'suitability': '仅可另立版本', 'reason': '周评分可抽样已验证日分数；周bar重算会改变窗口定义'},
                'monthly': {'suitability': '仅可另立版本', 'reason': '月评分抽样或月bar重算均需独立合同，不能继承日线有效性'}}
    if flags['event']:
        return {'daily': {'suitability': '事件可用后条件适合', 'reason': '需披露/申报可用时钟，事件前不得填值'},
                'weekly': {'suitability': '条件适合', 'reason': '仅取周决策时已知事件，延迟可能弱化短期效应，期限另定'},
                'monthly': {'suitability': '作者月度项优先', 'reason': 'OSAP/JKP月度接口可接，月桶不证明月初已知；短事件窗另测'}}
    if flags['financial']:
        return {'daily': {'suitability': '可延用但不优先', 'reason': '公开后按日延用；同一报表不增加独立季度/年度观测'},
                'weekly': {'suitability': '条件适合', 'reason': '周评分使用当时已知报表；不把财报窗口换成周数'},
                'monthly': {'suitability': '优先', 'reason': '适合原作者月度特征及低频报表，公开date与市场分母仍分别对齐'}}
    if group in {'TALIB', 'QLIB'}:
        return {'daily': {'suitability': '优先或默认起点', 'reason': 'stocks日bar具备；完整收盘数据后计算，具体输入版本仍须验'},
                'weekly': {'suitability': '条件适合，另立bar版本', 'reason': '先按交易日历聚合完整周OHLCV再重算；窗口单位变为周bar，不能平均日指标'},
                'monthly': {'suitability': '条件适合，另立bar版本', 'reason': '先聚合完整月bar再重算，需足够月历史；原日线结果不能直接继承'}}
    return {'daily': {'suitability': '原月度定义不直接适用', 'reason': '保留卡片月/日窗口；改每日端点须另冻版本'},
            'weekly': {'suitability': '可另设评分日程', 'reason': '周决策可消费已验证月度或滚动定义，不能把12个月默换52周'},
            'monthly': {'suitability': '优先', 'reason': 'OSAP/JKP现有月度定义；收益端点与跳月规则仍逐项核'}}


def test_types(row, flags):
    kind = row['indicator_type']
    if row['data_support_status'] == '非待测指标':
        return ['按对象核组合恒等式/工具数值/数据构造', '未来训练目标只用于成熟标签，禁止作为评分输入']
    tests = ['先独立逐点/边界数值检查及PIT与窗口核验']
    if flags['risk'] or ('周期' in kind or '滤波' in kind):
        tests += ['风险/回归/状态估计的误差、稳定性与基准对照', '若另提预测假设，再注册横截面或时序效果检验']
    elif '形态' in kind or '离散' in row['root_category']:
        tests += ['离散事件发生率、确认后条件收益与对照事件', '不对稀疏事件强制连续Rank IC或等量分组']
    elif flags['model']:
        tests += ['冻结时间切分后做特征/融合增量消融与同数据简单基线', '训练变换仅拟合训练期，登记全部窗口与试验']
    elif flags['event']:
        tests += ['公告/事件可用后的条件收益与匹配基线', '连续分数可补Rank IC；离散事件按事件设计']
    else:
        tests += ['连续横截面分数的Rank IC/覆盖/分组收益/衰减与基线', '时间外稳健性；约定执行和成本后再评估组合净表现']
    return tests


def main():
    frozen_hashes = {str(p): sha(p) for p in OUT.parent.iterdir() if p.is_file()}
    rows = json.loads(SOURCE.read_text())
    queue, registry = [], {}
    for position, row in enumerate(rows, 1):
        sid, state = row['source_id'], row['data_support_status']
        target, why, flags = classify(row)
        destination = target if state in ACTIVE else {'缺核心数据': 'H_DATA', '定义待明确': 'H_DEFINITION', '非待测指标': 'REFERENCE'}[state]
        deps = list(walk(row['input_bindings']))
        source_deps = sorted({b['dependency_source_id'] for b in deps if b.get('dependency_source_id') and b['dependency_source_id'] != sid})
        gates = ['用途股票池/稳定证券键与历史合格区间', '用途快照/单位/缺失政策', '信号可用时间严格先于成交时间', '定义与数值检查通过后方可进入效果实验']
        if flags['financial']:
            gates += ['AR维度、实际公开date、财报期/币种及年度或季度连续性']
        if flags['industry']:
            gates += ['所需行业层级/分类有效期及当期截面资格']
        if flags['event']:
            gates += ['事件/申报可用时刻及历史样本，不能以期末date替代']
        if flags['risk']:
            gates += ['匹配作者口径的基准/RF和回归因果窗口']
        if flags['model']:
            gates += ['模型/融合方向与目标、训练/验证/测试及变换拟合范围']
        constraints = row.get('definition_constraints', {})
        if constraints:
            gates += ['本项算子/缺失/窗口合同：' + text(constraints)]
        if '未发行' in row.get('implementation_release_status', ''):
            gates += ['固定未发行源码的实现路径和数值验收；不得假定已安装库支持']
        blocked = [{'input': b['input'], 'status': b['status'], 'reason': b['note']}
                   for b in deps if b['status'] in {'缺核心数据', '定义待明确'}]
        is_qlib = row['source_group'] == 'QLIB'
        variants = row['definition'] if is_qlib else [{'formula': row['definition']}]
        units = []
        for variant in variants:
            expression = variant['formula']
            if isinstance(expression, dict):
                expression = expression.get('catalog_version_expression', expression)
            # Exact strings only. No algebraic simplification, name-based merging
            # or assumption that OSAP and JKP have identical returns/inputs.
            context = {'expression': expression, 'source_group': row['source_group'],
                       'source_version': row['source_version'],
                       'input_contract': sorted(row['actual_table_fields']),
                       'required_symbols': sorted(set(row['required_fields'])),
                       'window': None if is_qlib else row['window_unit_notes'],
                       'availability': row['availability_notes'],
                       'definition_constraints': constraints,
                       'frequency': row['input_score_frequency_notes']}
            uid = hashlib.sha256(text(context).encode()).hexdigest()
            if uid not in registry:
                registry[uid] = {'unit_id': uid, 'owner_source_id': sid, 'expression': expression,
                                 'identity_context': context, 'references': [],
                                 'execution_rule': '同unit与同数据/证券池/时钟/参数配置只计算一次；各来源ID独立保留评分和结论'}
            ref = {'source_id': sid, 'variant_column': variant.get('column'), 'source_family': variant.get('source_family')}
            registry[uid]['references'].append(ref)
            units.append({'unit_id': uid, 'owner_source_id': registry[uid]['owner_source_id'], 'variant_column': variant.get('column')})
        formula_size = len(text(row['definition']))
        complexity = ('L3_复合或模型' if flags['model'] or row['source_group'] == 'FORMULAIC101' else
                      'L2_多步或状态' if source_deps or formula_size > 1800 or flags['event'] or flags['risk'] else 'L1_局部算术或单窗口')
        modules = ['证券/日期/PIT适配', '缺失及窗口检查', '共同评分与报告接口']
        if sid.endswith(':Mom12m'):
            modules += ['既有sharadar_adapter.mom12m；仍由D任务验收']
        elif sid.endswith(':AssetGrowth'):
            modules += ['既有sharadar_adapter.asset_growth；仍由D任务验收']
        elif row['source_group'] == 'TALIB':
            modules += ['待绑定固定版本TA调用或等价实现，非已实现声明']
        elif is_qlib:
            modules += ['固定Qlib表达式与共享Ref/滚动算子，待数据接入和逐值验收']
        elif flags['financial']:
            modules += ['AR财报与年季转换适配', '按原卡注册财务算式，未实现者仍待实现']
        else:
            modules += ['按原卡注册收益/统计/事件算子，未实现者仍待实现']
        queue.append({'source_id': sid, 'source_order': position, 'concept_family': row['concept_family'],
                      'root_category': row['root_category'], 'indicator_type': row['indicator_type'],
                      'support_status': state, 'current_stage': '排程登记；首对D任务续验收' if destination == 'B00' else ('排程登记；待适配/数值验收' if state in ACTIVE else '隔离登记；' + state),
                      'required_data_use': {'input_symbols': row['required_fields'], 'table_fields': row['actual_table_fields'],
                                            'purpose': '按本卡公式构造历史可用输入与评分；未来收益仅作独立事后标签',
                                            'window': row['window_unit_notes'], 'actual_data_loaded_here': False},
                      'formula_complexity': {'level': complexity, 'basis': '已映射依赖层、表达式结构长度和对象类型的排程估计，非运行耗时测量'},
                      'reuse_modules': modules, 'recommended_batch': destination, 'target_batch_after_resolution': target,
                      'batch_reason': why, 'dependency_flags': flags,
                      'prerequisites': gates, 'source_dependency_ids': source_deps,
                      'specific_unresolved_dependencies': blocked,
                      'suitable_test_types': test_types(row, flags),
                      'frequency_suitability': frequencies(row, flags),
                      'frequency_gate': '适合性仅为设计判断；本项支持状态和用途数据门槛通过前不代表可执行',
                      'execution_units': units,
                      'family_relation': {'candidate_concept': row['root_category'], 'source_family_preserved': row['concept_family'],
                                          'equivalence_proven': False, 'rule': '同主题仅作关联；不自动合并跨来源窗口、口径或方向'},
                      'research_conclusion': '尚未产生', 'experiment_executed_in_this_task': False,
                      'next_stage': '不执行逐股效果实验，按对象作参考/工具核验' if state == '非待测指标' else ('先解决本项缺口，再分流target_batch' if state not in ACTIVE else '适配与独立数值验收，再冻结检验合同后进入研究'),
                      'support_evidence_paths': row['evidence_paths'], 'source_matrix': str(SOURCE)})
    save('execution_queue.json', queue)
    with (OUT / 'execution_queue.csv').open('w', encoding='utf-8-sig', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(queue[0]))
        writer.writeheader()
        for row in queue:
            writer.writerow({k: text(v) if isinstance(v, (list, dict)) else v for k, v in row.items()})
    save('expression_registry.json', list(registry.values()))
    plan = {'version': VERSION, 'status': '排程清单已登记；未启动实验',
            'goal_boundary': '首对只验框架；完整Goal仍涵盖多类因子、真实逐股研究与选股复用，不因两项通过而完成。队列登记也不等Goal完成。',
            'selection_policy': '按原料/时序/算子复用与实现复杂度排序，不按预期收益；不是全表一律顺序等待。',
            'batch_size_policy': '每次由中控从已具备自身前置条件的批次选择少量项；不得本脚本自动全量执行。',
            'batch_prerequisite_policy': 'B10/B20可独立推进；B40需季度适配，B50需历史行业，B60需事件时序，B70需基准，B80需训练合同。无需等待此前批次全部ID完成。',
            'source_counts': dict(collections.Counter(r['source_group'] for r in rows)),
            'support_counts': dict(collections.Counter(r['support_status'] for r in queue)),
            'active_count': sum(r['support_status'] in ACTIVE for r in queue),
            'isolated_count': sum(r['support_status'] not in ACTIVE for r in queue),
            'batches': [{'batch_id': b, 'name': info[0], 'order': info[1], 'scope': info[2],
                         'count': sum(r['recommended_batch'] == b for r in queue),
                         'source_ids': [r['source_id'] for r in queue if r['recommended_batch'] == b]}
                        for b, info in BATCHES.items()],
            'dedup_policy': 'expression_registry以完整字符串及来源/输入/窗口/可用时序合同取键，不代数化简；运行缓存再加用途快照、股票池、评分时钟和参数。完全一致执行单元仅跑一次，源ID不删。',
            'qlib_count_basis': '冻结矩阵已保留510个不同表达式；上游518列中8个完全同式别名已在原43族合并。本队列不重新展开成518次运行。',
            'source_matrix_sha256': frozen_hashes[str(SOURCE)], 'source_matrix': str(SOURCE),
            'code_sha256': sha(Path(__file__)), 'command': 'python3 ' + str(Path(__file__).resolve())}
    save('batch_plan.json', plan)
    # Check exported values and source immutability, not implementation details.
    exported = json.loads((OUT / 'execution_queue.json').read_text())
    with (OUT / 'execution_queue.csv').open(encoding='utf-8-sig', newline='') as f:
        exported_csv = list(csv.DictReader(f))
    batch_ids = [sid for b in plan['batches'] for sid in b['source_ids']]
    source_map = {r['source_id']: r for r in rows}
    checks = {
        'exact_1153_unique_source_ids': len(exported) == len({r['source_id'] for r in exported}) == 1153 and set(source_map) == {r['source_id'] for r in exported},
        'all_support_states_preserved': all(r['support_status'] == source_map[r['source_id']]['data_support_status'] for r in exported),
        '795_active_358_isolated': plan['active_count'] == 795 and plan['isolated_count'] == 358,
        'every_id_one_batch': len(batch_ids) == len(set(batch_ids)) == 1153 and set(batch_ids) == set(source_map),
        'isolation_destinations_preserved': all(r['recommended_batch'] == {'缺核心数据': 'H_DATA', '定义待明确': 'H_DEFINITION', '非待测指标': 'REFERENCE'}[r['support_status']] for r in exported if r['support_status'] not in ACTIVE),
        'csv_json_ids_states_and_batches_equal': len(exported_csv) == 1153 and all(c['source_id'] == r['source_id'] and c['support_status'] == r['support_status'] and c['recommended_batch'] == r['recommended_batch'] for c, r in zip(exported_csv, exported)),
        'all_rows_have_three_frequency_reasons': all(set(r['frequency_suitability']) == {'daily', 'weekly', 'monthly'} and all(v['reason'] for v in r['frequency_suitability'].values()) for r in exported),
        'no_experiments_or_conclusions': all(r['research_conclusion'] == '尚未产生' and r['experiment_executed_in_this_task'] is False for r in exported),
        'source_dependencies_have_queue_destinations': all(s in source_map for r in exported for s in r['source_dependency_ids']),
        'every_execution_unit_has_one_owner': all(u['unit_id'] in registry and u['owner_source_id'] == registry[u['unit_id']]['owner_source_id'] for r in exported for u in r['execution_units']),
        'qlib510_distinct_units_not_518_runs': sum(len(r['execution_units']) for r in exported if r['source_id'].startswith('QLIB:')) == 510 and len({u['unit_id'] for r in exported if r['source_id'].startswith('QLIB:') for u in r['execution_units']}) == 510,
        'all_existing_frozen_files_unchanged': all(Path(p).is_file() and sha(Path(p)) == digest for p, digest in frozen_hashes.items()),
    }
    result = {'status': 'PASS' if all(checks.values()) else 'ISSUES', 'checks': checks,
              'passed': sum(checks.values()), 'total': len(checks),
              'source_count': len(rows), 'active_count': plan['active_count'], 'isolated_count': plan['isolated_count'],
              'batch_counts': {b['batch_id']: b['count'] for b in plan['batches']},
              'execution_units': len(registry), 'unit_references': sum(len(r['execution_units']) for r in exported),
              'source_snapshot_hashes': frozen_hashes, 'code_sha256': plan['code_sha256'],
              'scope': '队列登记和计数核验通过，不是排程规则逐项人工接受、研究或数值通过'}
    save('validation_result.json', result)
    print(json.dumps({k: v for k, v in result.items() if k != 'source_snapshot_hashes'}, ensure_ascii=False, indent=2))
    if not all(checks.values()):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
