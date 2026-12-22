"""Read the admitted research publication in the normal Portal."""
from decimal import Decimal
from html import escape
import sqlite3
from urllib.parse import urlencode

from domains.user_config.routes import parse_query

from . import admitted, feedback, page


PAGE = '/apps/web/admitted-research-history'
RESEARCH_API = admitted.API + '/research-annotations'
ETF_API = admitted.API + '/etf-observations'


def label(run):
    if run['policy_scope'] == 'combined':
        return '2018 政策组合 · AssetGrowth + Mom12m'
    name = run['strategy_id'].rsplit(':', 1)[-1]
    scope = {'value': '中长期价值', 'short_term': '短期机会', 'etf': 'ETF 历史模拟',
             'cash_option': '现金结算期权历史模拟', 'physical_option': '实物结算期权历史模拟'}[run['policy_scope']]
    return escape(f'{name} · {scope}')


def render(template, cutoff, result, runs, receipts=(), research_receipts=(), *, etf_receipts=(), kind='single'):
    selected = result['requested_run'] if result else ''
    clock = {'decision_at': cutoff} if cutoff else {}
    single_url = PAGE + ('?' + urlencode(clock) if clock else '')
    combined_url = PAGE + '?' + urlencode({'kind': 'combined', **clock})
    archive_url = page.PAGE + '?' + urlencode({'window': '2018-03-to-06', 'strategy': 'combined', **clock})
    def view_link(href, label, active=False):
        current = ' aria-current="page"' if active else ''
        return f'<a class="button" href="{escape(href)}"{current}>{label}</a>'

    selector = ('<nav class="history-asof" aria-label="历史模拟类型">'
                + view_link(single_url, '单策略', kind == 'single')
                + view_link(combined_url, '2018 政策组合', kind == 'combined')
                + view_link(archive_url, '2018 固定历史基准') + '</nav>')
    contents = ('<section class="page-heading"><div><h1>已准入模拟账本</h1></div>'
                f'<a class="button" href="{page.PAGE}">返回历史研究绩效</a></section>'
                + selector +
                f'<form class="history-asof" method="get" action="{PAGE}">'
                '<label for="admitted-at">判断时点（ISO 8601，含时区）</label>'
                f'<input id="admitted-at" name="decision_at" value="{escape(cutoff or "")}">'
                f'<input type="hidden" name="run_id" value="{escape(selected)}">'
                f'<input type="hidden" name="kind" value="{kind}">'
                '<button class="button" type="submit">查询</button></form>')
    if result:
        if result['status'] == 'available':
            run, report = result['run'], result['report']
            details = (f'<p class="history-body">{label(run)} · 截面 {report["event_upper_seq"]}</p>'
                       '<dl class="history-details">'
                       f'<div><dt>03 准入</dt><dd>{page.time_text(run["admitted_at"])}</dd></div>'
                       f'<div><dt>Portal 登记</dt><dd>{page.time_text(run["registered_at"])}</dd></div>'
                       f'<div><dt>原风险版本</dt><dd><code>{escape(run["policy_id"])}</code></dd></div></dl>')
            display_report = {**report, 'benchmarks': [dict(point, kind=kind)
                                                       for kind, point in report['benchmarks'].items()]}
            display = {**result, 'report': display_report, 'strategy_split': result.get('strategy_split', []),
                       'config_history': {'versions': []},
                       'feedback': {'status': 'available', 'feedback': result['feedback']}}
            contents += page.card('准入和登记', details, 'admitted-binding')
            option = report['execution_assumptions'].get('cash_option')
            if option:
                contract = f'{escape(option["instrument_id"])} · {option["contracts"]} 张 · 乘数 {option["multiplier"]}'
                points = escape(option["entry_premium_per_point"])
                premium = escape(option["entry_premium_usd"])
                source_at = page.time_text(option["official_set_available_at"])
                intake_at = page.time_text(option["official_set_received_at"])
                booked_at = (page.time_text(option["modeled_cash_posting_at"])
                             if option["modeled_cash_posting_at"] else "到期无现金应收")
                contents += page.card('期权结算', (
                    '<dl class="history-details">'
                    f'<div><dt>合约</dt><dd>{contract}</dd></div>'
                    f'<div><dt>权利金</dt><dd>{points} 点 · USD {premium}</dd></div>'
                    f'<div><dt>官方 SET 值</dt><dd>{escape(option["official_set_value"])}</dd></div>'
                    f'<div><dt>官方可用</dt><dd>{source_at}</dd></div>'
                    f'<div><dt>历史项目接收</dt><dd>{intake_at}</dd></div>'
                    f'<div><dt>模型现金入账</dt><dd>{booked_at}</dd></div></dl>'
                ), 'admitted-option')
            physical = report['execution_assumptions'].get('physical_option')
            if physical:
                decision = '确认行权并交割' if physical['decision'] == 'exercise' else '确认不行权'
                contents += page.card('实物交割', (
                    '<dl class="history-details">'
                    f'<div><dt>合约</dt><dd>{escape(physical["instrument_id"])}</dd></div>'
                    f'<div><dt>到期处置</dt><dd>{decision}</dd></div>'
                    f'<div><dt>交割股数</dt><dd>{physical["share_quantity"]}</dd></div>'
                    f'<div><dt>行权扣款</dt><dd>{escape(physical["exercise_debit_usd"])} USD</dd></div>'
                    f'<div><dt>模型入账截点</dt><dd>{page.time_text(physical["terminal_at"])}</dd></div></dl>'
                ), 'admitted-physical-option')
            contents += page.config_card(display) + page.report_cards(display) + page.feedback_card(display)
            if receipts:
                recipients = {'01': '01 投资研究', '02': '02 量化选股'}
                attachments = {'unlinked_strategy_observation': '独立策略观察',
                               'frozen_02_target_set': '原目标版本'}
                rows = [(recipients[row['consumer']], attachments[row['research_attachment']],
                         page.time_text(row['received_at'])) for row in receipts]
                contents += page.card('反馈接收', page.table(('接收方', '关联范围', '实际接收时间'), rows),
                                      'feedback-receipts')
        else:
            registration = (' 登记时间 ' + page.time_text(result['registered_at'])) if 'registered_at' in result else ''
            contents += f'<p class="history-body">该判断时点尚无可用报告。{registration}</p>'
    else:
        rows = []
        for item in runs:
            run = item['run']
            query = {'run_id': run['source_run_id']}
            if kind == 'combined':
                query['kind'] = kind
            if cutoff:
                query['decision_at'] = cutoff
            contents_url = escape(PAGE + '?' + urlencode(query))
            rows.append((f'<a href="{contents_url}">{label(run)}</a>',
                         page.time_text(item['feedback']['available_at']),
                         escape(item['report']['closing_nav'] + ' ' + item['report']['currency'])))
        contents += (page.table(('研究模拟', '首次可用时间', '期末净值'), rows) if rows else
                     '<p class="history-body">该判断时点尚无已准入并发布的模拟报告。</p>')
    if research_receipts is None:
        contents += page.card('02 研究接收', '<p>研究接收记录暂不可用。</p>', 'research-annotations')
    elif research_receipts:
        rows = [(escape(row['symbol']), page.time_text(row['decision_at']), page.time_text(row['received_at']),
                 escape(row['original_02_batch_id']), '研究已接收，分析目标未生成') for row in research_receipts]
        contents += page.card('02 研究接收', page.table(
            ('证券', '历史决策', '实际接收', '原 02 批次', '状态'), rows), 'research-annotations')
    if etf_receipts is None:
        contents += page.card('ETF 研究观察', '<p>ETF 研究观察暂不可用。</p>', 'etf-observations')
    elif etf_receipts:
        rows = [(escape(row['symbol']), escape(row['listing_mic'] + ' · ' + row['currency']),
                 escape(row['factor_id'] + ' · ' + row['period_id']),
                 page.decimal_percent(Decimal(row['research_score']) * 100),
                 page.time_text(row['source_research_available_at']), page.time_text(row['received_at']))
                for row in etf_receipts]
        details = page.table(('证券', '市场和币种', '因子和月份', '研究值', '源研究可用', '02 实际接收'), rows)
        details += ('<p class="history-body">仅供研究。待补 ETF 策略资格、有效模拟风险版本、'
                    '可执行报价和获准的账户资金。尚无分析目标或订单。</p>')
        contents += page.card('ETF 研究观察', details, 'etf-observations')
    shell = page.shell(template, title='已准入模拟账本', footer='历史研究模拟')
    return page.replace_once(shell, '<main id="content"></main>',
                             '<main id="content" class="history-dashboard">' + contents + '</main>')


def get(handler, url, state_dir, template):
    is_page = url.path == PAGE

    def error(status, code, detail):
        if is_page:
            return handler.send_body(status, 'text/plain', detail.encode())
        return handler.send_json(status, {'error': code})

    if handler.headers.get_all('Host') != [f'127.0.0.1:{handler.server.server_port}']:
        return error(400, 'INVALID_HOST', '请从本机 Portal 打开。')
    is_etf_api = url.path == ETF_API
    is_research_api = url.path == RESEARCH_API or is_etf_api
    try:
        if is_research_api:
            query = parse_query(url.query, {'as_of', 'receipt_id'})
            if 'receipt_id' in query and not admitted.RUN_ID.fullmatch(query['receipt_id']):
                return error(400, 'INVALID_RESEARCH_RECEIPT_ID', '')
            cutoff = admitted.timestamp(query['as_of']) if 'as_of' in query else None
        else:
            allowed = {'run_id', 'decision_at', 'kind'} if is_page else {'decision_at', 'kind'}
            query = parse_query(url.query, allowed)
            kind = query.get('kind', 'single')
            if kind not in {'single', 'combined'}:
                return error(400, 'INVALID_ADMITTED_HISTORY_KIND', '历史模拟类型有误。')
            cutoff = admitted.timestamp(query['decision_at']) if query.get('decision_at') else None
            run_id = query.get('run_id', '') if is_page else url.path.removeprefix(admitted.API + '/')
            if (run_id or not is_page) and not admitted.RUN_ID.fullmatch(run_id):
                return error(400, 'INVALID_03_RUN_ID', '模拟运行 ID 有误。')
    except (ValueError, OverflowError):
        return error(400, 'INVALID_QUERY', '请输入含时区的 ISO 8601 判断时点。')
    try:
        if is_research_api:
            store = feedback.ReceiptStore(feedback.receipt_path(state_dir))
            known = cutoff or store.now()
            read_items = store.etf_observations if is_etf_api else store.research_receipts
            items = read_items(known, query.get('receipt_id'))
            if 'receipt_id' in query and not items:
                return error(404, 'RESEARCH_RECEIPT_NOT_VISIBLE', '')
            return handler.send_json(200, {'known_as_of': known, 'items': items})
        if kind == 'combined':
            from .combined_admitted import CombinedHistory

            db = CombinedHistory(state_dir)
        else:
            db = admitted.AdmittedHistory(admitted.history_path(state_dir))
        observed = db.now()
        if cutoff and admitted.instant(cutoff) > admitted.instant(observed):
            return error(400, 'ADMITTED_HISTORY_CUTOFF_IN_FUTURE', '判断时点不能晚于当前时间。')
        known = cutoff or observed
        if run_id:
            result = db.view(run_id, known)
            receipts = []
            if kind == 'single' and result['status'] == 'available':
                store = feedback.ReceiptStore(feedback.receipt_path(state_dir))
                receipts = store.received_by(result['feedback']['feedback_id'], result['decision_at'])
            if not is_page:
                return handler.send_json(200, {**result, 'receipts': receipts} if receipts else result)
            # The form keeps the requested run even before its publication is available.
            contents = render(template, cutoff, {**result, 'requested_run': run_id}, [], receipts, kind=kind)
        else:
            runs = db.published_runs(known)
            try:
                store = feedback.ReceiptStore(feedback.receipt_path(state_dir))
                annotations = store.research_receipts(known) if kind == 'single' else []
            except (OSError, sqlite3.Error, ValueError, KeyError, TypeError):
                annotations = None
            etf_rows = []
            if kind == 'single':
                try:
                    store = feedback.ReceiptStore(feedback.receipt_path(state_dir))
                    etf_rows = store.etf_observations(known)
                except (OSError, sqlite3.Error, ValueError, KeyError, TypeError):
                    etf_rows = None
            contents = render(template, cutoff, None, runs, research_receipts=annotations,
                              etf_receipts=etf_rows, kind=kind)
        return handler.send_body(200, 'text/html', contents.encode())
    except (ValueError, OverflowError) as exc:
        if is_research_api:
            if str(exc) in ('RESEARCH_RECEIPT_CUTOFF_IN_FUTURE', 'ETF_OBSERVATION_CUTOFF_IN_FUTURE'):
                return error(400, str(exc), '')
            return error(409, 'RESEARCH_RECEIPT_INTEGRITY_INVALID', '')
        if str(exc) == 'ADMITTED_HISTORY_UNKNOWN':
            return error(404, 'ADMITTED_HISTORY_UNKNOWN', '这一研究运行尚未登记。')
        return error(409, 'ADMITTED_HISTORY_BINDING_INVALID', '账本和报告版本校验失败。')
    except (OSError, sqlite3.Error, KeyError, TypeError):
        if is_research_api:
            return error(503, 'RESEARCH_RECEIPT_UNAVAILABLE', '')
        return error(503, 'ADMITTED_HISTORY_UNAVAILABLE', '历史模拟账本暂时无法读取。')
