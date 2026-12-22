"""Issuer cash/split history plus cached vendor event dates;no wealth-return labels."""
import csv,hashlib,json,re
from datetime import datetime,timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from bs4 import BeautifulSoup
ROOT=Path(__file__).resolve().parent
BOARD=ROOT.parents[1]

def date(s):
    s=s.replace('*','').strip()
    s=re.sub(r'\s*,\s*',', ',s)
    for fmt in ['%B %d, %Y','%b %d, %Y']:
        try:return datetime.strptime(s,fmt).date().isoformat()
        except ValueError:pass
    raise ValueError(s)

def csvout(p,rs):
    with p.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rs[0]));w.writeheader();w.writerows(rs)

def main():
    src=ROOT/'raw/AAPL_dividend_history.html';h=hashlib.sha256(src.read_bytes()).hexdigest()
    soup=BeautifulSoup(src.read_bytes(),'html.parser');assert 'Dividend amounts not split adjusted.' in soup.get_text(' ',strip=True)
    events=[]
    for i,tr in enumerate(soup.find('table').find_all('tr')[1:]):
        cells=[x.get_text(' ',strip=True) for x in tr.find_all('td')]
        if not cells:continue
        assert len(cells)==5,cells
        announced,record,pay,amount,kind=cells
        cash=None if amount=='N/A' else float(amount.replace('$','').replace(',',''))
        split=re.search(r'(\d+)-for-(\d+)',kind)
        events.append(dict(symbol='AAPL',source_row_index=i+1,announcement_date=date(announced),record_date=date(record),payable_date=date(pay),
          cash_USD_per_held_share_nominal=cash,amount_basis='issuer states NOT split adjusted',event_type=kind,
          split_numerator=int(split.group(1)) if split else None,split_denominator=int(split.group(2)) if split else None,
          first_split_adjusted_trade_date=date(pay) if split else None,ex_dividend_date=None,
          exact_announcement_clock=None,actual_cash_receipt_timestamp=None,source_path=str(src.resolve()),source_sha256=h,
          limitation='Cash-payable date not actual receipt;record date not ex-date. Split starred payable column explicitly means first split-adjusted trading date.'))
    csvout(ROOT/'derived/AAPL_official_action_history.csv',events)
    vendor=[];joins=[];source_receipts=[]
    for symbol in ['AAPL','MSFT']:
        p=BOARD/'核查/OSAP_High52_2026-11-30'/(symbol+'_yahoo.json');j=json.loads(p.read_text())['chart']['result'][0]
        source_receipts.append(dict(path=str(p.resolve()),sha256=hashlib.sha256(p.read_bytes()).hexdigest(),bytes=p.stat().st_size,reused=True))
        for k,group in j.get('events',{}).items():
            for event in group.values():
                d=datetime.fromtimestamp(event['date'],timezone.utc).astimezone(ZoneInfo('America/New_York')).date().isoformat()
                vendor.append(dict(symbol=symbol,event_group=k,vendor_event_date=d,event_epoch_seconds=event['date'],
                  amount_vendor_split_basis=event.get('amount'),split_ratio=event.get('splitRatio'),
                  source_path=str(p.resolve()),source_sha256=source_receipts[-1]['sha256'],
                  date_status='VENDOR_DIVIDEND_EVENT_DATE_REQUIRES_EX_DATE_SEMANTIC_ACCEPTANCE' if k=='dividends' else 'VENDOR_SPLIT_EVENT_DATE',
                  limitation='Do not substitute adjusted cash amount for nominal pre-split amount;vendor event date does not provide pay/receipt time.'))
    for r in vendor:
        if r['symbol']!='AAPL' or r['event_group']!='dividends':continue
        # Date-window association is a candidate join, then independently check amount.
        # No ex-date is derived or filled from record date here.
        candidates=[e for e in events if e['event_type']=='Regular Cash' and 0<=(datetime.fromisoformat(e['record_date'])-datetime.fromisoformat(r['vendor_event_date'])).days<=7]
        if len(candidates)!=1:
            joins.append(dict(vendor_event_date=r['vendor_event_date'],join_status='AMBIGUOUS_OR_MISSING_ISSUER_EVENT'));continue
        e=candidates[0];factor=4 if r['vendor_event_date']<'2020-08-31' else 1
        residual=abs(r['amount_vendor_split_basis']*factor-e['cash_USD_per_held_share_nominal'])
        joins.append(dict(vendor_event_date=r['vendor_event_date'],issuer_announcement_date=e['announcement_date'],
          issuer_record_date=e['record_date'],issuer_payable_date=e['payable_date'],
          issuer_nominal_cash_USD=e['cash_USD_per_held_share_nominal'],vendor_split_basis_cash_USD=r['amount_vendor_split_basis'],
          official_split_conversion_factor=factor,cash_amount_residual_USD=residual,amount_check_pass=residual<1e-9,
          join_status='UNIQUE_NEARBY_EVENT_AMOUNT_CONFIRMED_EX_DATE_STILL_VENDOR_SOURCE',
          issuer_source_sha256=h,vendor_source_sha256=r['source_sha256']))
    csvout(ROOT/'derived/cached_vendor_action_events.csv',vendor)
    csvout(ROOT/'derived/AAPL_2019_2020_cash_amount_crosscheck.csv',joins)
    ms=BeautifulSoup((ROOT/'raw/MSFT_dividend_history.html').read_bytes(),'html.parser')
    frames=[dict(title=x.get('title'),src=x.get('src')) for x in ms.find_all('iframe')]
    summary=dict(official_AAPL_action_rows=len(events),official_AAPL_cash_rows=sum(e['cash_USD_per_held_share_nominal'] is not None for e in events),
      official_AAPL_split_rows=sum(e['split_numerator'] is not None for e in events),
      cached_vendor_events=len(vendor),AAPL_cash_amount_comparisons=len(joins),AAPL_amount_checks_passed=sum(r.get('amount_check_pass',False) for r in joins),
      cached_source_receipts=source_receipts,MSFT_dividend_page_iframes=frames,
      MSFT_regular_quarterly_history_status='PUBLIC_POWERBI_EMBED_NOT_ACQUIRED_AS_STRUCTURED_TABLE',
      opening_price_status='Cached independent2019-2020 OHLC andF1 vendor modes retained;opening convention not independently certified for all dates',
      wealth_label_rows_computed=0,
      remaining=['ex-date source semantics/acceptance and entitlement treatment','single price/share/cash basis per period','cash entitlement vs actual settlement availability','reinvestment or cash-accrual convention bound to label contract','all-stock historical qualification and action/terminal coverage'])
    (ROOT/'derived/action_input_summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(summary,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
