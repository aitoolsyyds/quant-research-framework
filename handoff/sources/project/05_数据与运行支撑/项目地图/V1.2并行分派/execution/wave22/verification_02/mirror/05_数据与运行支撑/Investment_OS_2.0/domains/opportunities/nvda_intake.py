"""Import the reviewed NVDA earnings case and its later price review, atomically."""
from contextlib import closing
from decimal import Decimal
import json

from . import store


KEY = 'nvda-short_term'
WAVE8 = store.RESEARCH / 'wave8'
RECEIPT_SHA = 'e0a5644cbdf982cb9170635b428414f91923578a1894dee1f67292714d93c115'
EMPTY_TERMS = ('executable_quote_usd', 'buy_price_cap', 'case_buy_price_cap', 'valid_until', 'order_target')


def verified_intake():
    receipt = store.read(WAVE8 / 'RESULT.json', RECEIPT_SHA)
    bindings = {item['path']: item['sha256'] for item in receipt['artifacts']}
    path = WAVE8 / 'temporary_intake.json'
    relative = str(path.relative_to(store.PROJECT))
    source_hash = bindings[relative]
    reply = store.read(path, source_hash)
    card, snapshot = reply['card'], reply['snapshot']
    store.require(reply['status'] == 'PASS_RESEARCH_REPLAY_EXECUTION_UNVERIFIED'
                  and card['card_id'] == store.digest({k:v for k,v in card.items() if k != 'card_id'})
                  and card['snapshot_sha256'] == snapshot['snapshot_sha256'] == store.digest(
                      {k:v for k,v in snapshot.items() if k != 'snapshot_sha256'}), 'NVDA_RESEARCH_PACKAGE_MISMATCH')
    security = snapshot['security']
    store.require(card['symbol'] == security['symbol'] == 'NVDA' and security['listing_mic'] == 'XNAS'
                  and card['instrument_id'] == security['instrument_id'] == 'SEC-CIK:0001045810:COMMON'
                  and card['local_intake_at'] == snapshot['captured_at_utc']
                  and card['decision'] == 'insufficient_evidence'
                  and card['execution_eligible'] is False and card['can_create_execution_target'] is False
                  and all(card[k] is None for k in EMPTY_TERMS), 'NVDA_RESEARCH_SCOPE_MISMATCH')
    sources = {r['id']:r['data'] for r in snapshot['versions']}
    forecast = sources['NVDA-ADJUSTED_PREVIEW']['payload']
    issuer = sources['NVDA-ISSUER_RELEASE']['payload']
    market = sources['NVDA-PRICE_REVIEW']['payload']
    cross = market['reported_cross']
    delta = Decimal(issuer['eps_non_gaap_usd']) - Decimal(forecast['adjusted_eps_usd'])
    store.require((forecast['adjusted_eps_usd'], issuer['eps_non_gaap_usd'], str(delta)) == ('2.47','2.68','0.21')
                  and str(delta) == card['source_specific_surprise_usd']
                  and store.iso(forecast['research_available_at_utc']) < store.iso(issuer['public_wire_display_minute_utc'])
                  and issuer['research_available_at_utc'] == card['decision_at']
                  and card['evidence_ids'] == snapshot['reconstruction_cutoffs'][card['decision_at']]
                  and all(store.iso(sources[k]['available_at']) <= store.iso(card['decision_at'])
                          for k in card['evidence_ids']) and 'NVDA-PRICE_REVIEW' not in card['evidence_ids'],
                  'NVDA_SOURCE_CLOCK_OR_COMPARISON_MISMATCH')
    store.require(market == reply['price_review'] and market['permitted_use'] == 'retrospective_reference_only'
                  and market['executable_quote_usd'] is None
                  and cross['reported_opening_price_usd'] == '159.23'
                  and market['yahoo_first_minute_open_usd'] == '159.19'
                  and all(cross[k] is None for k in ('native_itch_message','native_exchange_match_number',
                                                   'historical_feed_receive_time_utc','historical_event_timestamp_utc',
                                                   'historical_nbbo','historical_display_size'))
                  and sources['NVDA-PRICE_REVIEW']['available_at'] == snapshot['captured_at_utc']
                  and store.iso(card['research_valid_until']) < store.iso(snapshot['captured_at_utc']),
                  'NVDA_REVIEW_MUST_BE_RETROSPECTIVE_NO_EXECUTION')
    return reply, sources, relative, source_hash


def portal_records(reply, sources, relative, source_hash, imported):
    raw = reply['card']
    forecast, issuer, security, price = (sources[k]['payload'] for k in
        ('NVDA-ADJUSTED_PREVIEW','NVDA-ISSUER_RELEASE','NVDA-SECURITY','NVDA-PRICE_REVIEW'))

    def source_row(key, title, url, note):
        return {'id':key,'data':{**sources[key], 'document_id':title,
                       'source':{'url':url,'clock_basis':note}}}

    historical_evidence = [
        source_row('NVDA-PREVIEW','OANDA 财报前预告',sources['NVDA-PREVIEW']['payload']['source'],
                   '原文保留 11 月 11 日日期。作为独立公开交叉参考。'),
        source_row('NVDA-ADJUSTED_PREVIEW','TradingKey 公告前调整后 EPS 预期',forecast['source'],
                   '07:02:46 UTC 发表，按同日 07:05 UTC 的版次时间读取正文。'),
        source_row('NVDA-ISSUER_RELEASE','NVIDIA 第三季度正式财报',issuer['wire_source'],
                   '2026-11-17 21:20 UTC 显示公告，按 21:21 UTC 起读。SEC 受理时间另列。'),
        source_row('NVDA-SECURITY','Nasdaq 普通股历史身份',security['source'],
                   '同期 SEC 8-K 封面列明 NVDA 普通股及 Nasdaq Global Select Market。'),
    ]
    card = {k:v for k,v in raw.items() if k not in ('card_id','research_window_status_at_intake')}
    card.update(
        historical_evidence_as_of=raw['decision_at'],
        reason_codes=['缺 XNAS 原始开盘事件的精确时戳与配对编号。','NO_POINT_IN_TIME_EXECUTABLE_QUOTE'],
        supporting_evidence=[
            'TradingKey 公告前调整后 EPS 预期 2.47 美元，发行人公布调整后摊薄 EPS 2.68 美元，差额 +0.21 美元（8.50%）。',
            '营业收入 1,158 亿美元，高于 OANDA 预告中的 1,088.4 亿美元。',
            '研究观察窗截至纽约时间 11 月 18 日 16:00，交易有效期未建立。',
        ],
        counter_evidence=[
            '下季非 GAAP 毛利率指引 71.0%–72.0%，低于本季 74.9%。',
            '下季指引未计入中国数据中心计算收入。',
        ],
        invalidation_rule='EPS 或证券身份出现有效更正时撤回；缺合格事件或报价时禁止进入执行；首个常规交易日收盘结束观察。',
    )
    card['card_id'] = store.digest(card)
    common = {'scope':'historical','key':KEY,'title':'NVIDIA','symbol':'NVDA',
              'evidence_mode':'historical_research','source_capture_at':reply['snapshot']['captured_at_utc'],
              'source_capture_kind':'actual_public_research_intake', 'source_artifact':relative,
              'snapshot_artifact':relative,'source_sha256':source_hash,'source_card_id':raw['card_id']}
    base = {**common,'card':card,'change':None,'evidence':historical_evidence}
    archive_card = {k:v for k,v in card.items() if k != 'card_id'}
    archive_card.update(decision_at=imported, research_window_status_at_intake='expired',
                        supporting_evidence=[*card['supporting_evidence'],
                            '事后开盘竞价表列 159.23 美元及 4,576,207 股。Yahoo 首分钟栏为 159.19 美元。',
                            '观察窗已关闭。两项价格仅供复盘，缺交易所原始逐笔与可执行双边报价。'],
                        evidence_ids=[*card['evidence_ids'],'NVDA-PRICE_REVIEW'])
    archive_card['card_id'] = store.digest(archive_card)
    archive_change = {'action':'revise','supersedes':card['card_id'],
                      'replacement':archive_card['card_id'],'effective_at':imported}
    archive_row = source_row('NVDA-PRICE_REVIEW','事后竞价与区间价格',price['reported_cross']['source'],
                             '159.23 美元来自第三方竞价索引；159.19 美元来自 Yahoo 区间栏。未取得 XNAS 原始配对消息。')
    archive = {**common,'card':archive_card,'change':archive_change,'price_review':price,
               'evidence':[*historical_evidence,archive_row]}
    return base, archive


def append(path):
    reply, sources, relative, source_hash = verified_intake()
    with closing(store.connect(path,'rw')) as db, db:
        db.execute('BEGIN IMMEDIATE')
        existing = [store.verified_row(r) for r in db.execute(
            'SELECT * FROM opportunity_version WHERE scope=? AND key=? ORDER BY decision_time', ('historical',KEY))]
        adopted = [item for item in existing if item.get('source_sha256') == source_hash]
        if adopted:
            store.require(len(adopted) == 2, 'NVDA_EXISTING_PAIR_INCOMPLETE')
            imported = adopted[0]['portal_imported_at']
            records = portal_records(reply,sources,relative,source_hash,imported)
            store.require(list(adopted) == [{**item,'portal_imported_at':imported} for item in records],
                          'NVDA_EXISTING_PAIR_MISMATCH')
            inserted = 0
        else:
            store.require(not existing, 'NVDA_OPPORTUNITY_KEY_ALREADY_IN_USE')
            imported = store.now()
            store.require(imported > store.iso(reply['snapshot']['captured_at_utc']), 'NVDA_IMPORT_PRECEDES_SOURCE')
            records = portal_records(reply,sources,relative,source_hash,imported)
            for item in records:
                card = item['card']
                db.execute('INSERT INTO opportunity_version VALUES(?,?,?,?,?,?,?)', (
                    card['card_id'],item['scope'],item['key'],store.iso(card['decision_at']),imported,
                    store.digest(item),json.dumps(item,ensure_ascii=False,sort_keys=True)))
            inserted = len(records)
    return {'inserted':inserted,'portal_imported_at':imported,'records':records}
