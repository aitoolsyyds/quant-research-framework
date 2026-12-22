"""Read frozen catalog dependencies; register review scope, never accept data or run factors."""
from pathlib import Path
from collections import Counter
from datetime import datetime, timezone
import json

HERE = Path(__file__).resolve().parent
CONTROLLER = HERE.parent
LEDGER = CONTROLLER / '阶段5_数据用途就绪清单_v2.json'

def main():
    catalog = json.loads(LEDGER.read_text())
    rows = catalog['rows']
    ids = [r['source_id'] for r in rows]
    assert len(ids) == len(set(ids)) == 1153
    active = [r for r in rows if r['support_classification'] in ('可支持', '需适配')]
    assert len(active) == 795
    domains = {
        'UNIVERSE_CLOCK': {'purpose': '所有逐股用途共用：证券键、历史资格、交易日历与可用时点', 'gate': '历史资格回推假设、类股连接和时钟边界须完成适用性判断'},
        'PRICE_VOLUME': {'purpose': '行情数值、拆股基准、日周月合成与缺口', 'gate': '全源质量覆盖与用途对应，不以21例验收替代全部字段'},
        'FINANCIAL': {'purpose': '年季/TTM财报、版本、币种、单位与披露时点', 'gate': '现有ARY资产个案不能代替404项财务需求验收'},
        'SIZE_INDUSTRY': {'purpose': '历史市值、公司/类股口径、SIC与行业', 'gate': '全量市值交付待独立验收，当前行业字段不能历史回填'},
        'HOLDINGS': {'purpose': '持仓披露、修订、数量单位及2013起覆盖', 'gate': '须按披露时点构造，不能按报告期直接当时可知'},
        'ACTIONS_LABELS': {'purpose': '所有后续收益用途共用：股息、并购、分拆、退市及终止权利', 'gate': '未解区间须量化；排除本身不能证明结论无偏'},
    }
    membership = []
    table_counts = Counter()
    for row in active:
        fields = row['required_table_fields']
        tables = {x.split('.')[0] for x in fields}
        assert tables <= {'stocks', 'fundamentals', 'tickers', 'daily', 'actions', 'holdings', 'holdings_ticker'}, tables
        table_counts.update(tables)
        needs = {'UNIVERSE_CLOCK'}
        if 'stocks' in tables: needs.add('PRICE_VOLUME')
        if 'fundamentals' in tables: needs.add('FINANCIAL')
        if 'daily' in tables or any(x in fields for x in ('tickers.siccode', 'tickers.industry', 'fundamentals.marketcap', 'fundamentals.ev')):
            needs.add('SIZE_INDUSTRY')
        if tables & {'holdings', 'holdings_ticker'}: needs.add('HOLDINGS')
        if 'actions' in tables: needs.add('ACTIONS_LABELS')
        membership.append({'source_id': row['source_id'], 'input_review_domains': sorted(needs),
                           'future_return_evaluation_domain': 'ACTIONS_LABELS',
                           'required_table_fields': fields, 'data_use_acceptance': None})
    for name, domain in domains.items():
        domain['direct_input_entry_count'] = sum(name in x['input_review_domains'] for x in membership)
        domain['status'] = 'PENDING_PURPOSE_SPECIFIC_REVIEW'
    result = {
        'created_at_utc': datetime.now(timezone.utc).isoformat(),
        'workflow_id': catalog['workflow_id'], 'status': 'DEPENDENCY_INVENTORY_ONLY_NOT_ACCEPTANCE',
        'source_ledger': str(LEDGER), 'source_count': 1153, 'active_entry_count': 795,
        'held_or_reference_entry_count': 358, 'distinct_factor_count': 'NOT_INFERRED',
        'counts_overlap': True, 'direct_table_entry_counts': dict(table_counts),
        'common_label_dependency_applies_only_if_future_returns_are_used': True,
        'domains': domains, 'entries': membership,
        'excluded_entries': [{'source_id': r['source_id'], 'classification': r['support_classification'],
                              'stage5_review_status': r['stage5_review_status']}
                             for r in rows if r not in active],
        'factor_calculations_run': False, 'effect_tests_run': False,
    }
    assert len(result['entries']) + len(result['excluded_entries']) == 1153
    (HERE / '数据用途依赖盘点.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps({k: result[k] for k in ('status','source_count','active_entry_count','held_or_reference_entry_count','direct_table_entry_counts')}, ensure_ascii=False))

if __name__ == '__main__':
    main()
