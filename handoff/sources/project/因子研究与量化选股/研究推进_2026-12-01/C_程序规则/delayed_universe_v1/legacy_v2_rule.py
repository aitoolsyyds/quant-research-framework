"""Pinned pure v2 predicates; stats, price loading and old filesystem writes omitted."""
import bisect

def code(s):
    try:return str(int(float(s)))
    except (ValueError,TypeError):return ''

def state(values,day,endfield):
    if not values:return None
    i=bisect.bisect_right([r['start_date'] for r in values],day)-1
    if i<0:return None
    r=values[i];end=r[endfield]
    if end and (day>=end if endfield=='end_date_exclusive' else day>end):return None
    return r

def classify_v2(r, ctx, day):
    life = ctx.life
    exchanges = ctx.exchanges
    sics = ctx.sics
    venue_bad = ctx.venue_bad
    sic_bad = ctx.sic_bad
    unit_perms = ctx.unit_perms
    sym = r['ticker']
    pid = int(r['permaticker'])
    lr = life[sym]
    positive = [d for col in ['listed_dates', 'initiated_dates'] for d in lr[col].split(';') if d]
    exits = [d for d in lr['last_trade_exit_dates'].split(';') if d]
    assert positive and len(exits) <= 1
    start = min(positive)
    end = exits[0] if exits else ''
    sep = [d for d in lr['common_unit_separation_dates'].split(';') if d]
    category = r['category']
    base_type = 'Preferred' not in category and 'Common Stock' in category
    vr = state(exchanges[sym], day, 'end_date_inclusive')
    sr = state(sics[sym], day, 'end_date_exclusive')
    sic = code(sr['sic_code']) if sr else ''
    venue = vr['exchange'] if vr else ''
    reason = 'ELIGIBLE_VENDOR_RECONSTRUCTION'
    uncertain = False
    if day < start:
        reason = 'BEFORE_SOURCE_LISTED_OR_INITIATED_ANCHOR'
    elif end and day > end:
        reason = 'AFTER_SOURCE_LAST_TRADE_EXIT'
    elif sym in venue_bad:
        reason = 'UNKNOWN_EXCHANGE_CHAIN_CONFLICT'
        uncertain = True
    elif not vr:
        reason = 'UNKNOWN_LEFT_CENSORED_VENUE'
        uncertain = True
    elif venue != 'NASDAQ':
        reason = 'NOT_NASDAQ_AT_MONTH_END'
    elif not base_type:
        reason = 'EXCLUDED_NONCOMMON_CATEGORY'
    elif category.startswith('ADR'):
        reason = 'UNKNOWN_FOREIGN_CERTIFICATE_TYPE'
        uncertain = True
    elif pid in unit_perms:
        reason = 'EXCLUDED_EXPLICIT_UNIT_SECURITY'
    elif sep and day < min(sep):
        reason = 'UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION'
        uncertain = True
    elif sym in sic_bad or not sic:
        reason = 'UNKNOWN_HISTORICAL_SIC_REIT_SCREEN'
        uncertain = True
    elif sic == '6798':
        reason = 'EXCLUDED_HISTORICAL_SIC6798_REIT_PROXY'
    elif r['isdelisted'] == 'Y' and (not end) and (day > r['lastpricedate']):
        reason = 'UNKNOWN_UNDATED_EXIT_AFTER_PRICE_COVERAGE'
        uncertain = True
    eligible = reason == 'ELIGIBLE_VENDOR_RECONSTRUCTION'
    return dict(sym=sym, pid=pid, lr=lr, start=start, end=end, sep=sep, category=category, vr=vr, sr=sr, sic=sic, venue=venue, reason=reason, uncertain=uncertain, eligible=eligible)
