"""Real date/field inputs for label-engine verification;no invented wealth or labels."""
import csv,gzip,hashlib,json,math,re
from pathlib import Path
from datetime import datetime
from bs4 import BeautifulSoup
ROOT=Path(__file__).resolve().parent
DATA=ROOT.parent
OLD=DATA/'纳斯达克免费数据获取_2026-11-30'
BOARD=DATA.parent

def output(p,rows):
    with p.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)

def main():
    cal=OLD/'derived/XNAS_alias_schedule_1971_2026.csv.gz'
    with gzip.open(cal,'rt') as f:calendar=[r for r in csv.DictReader(f) if '2018-01-01'<=r['session_date']<='2021-12-31']
    bydate={r['session_date']:r for r in calendar}
    output(ROOT/'derived/calendar_2018_2021_input.csv',calendar)
    with (OLD/'derived/price_coverage.csv').open() as f:coverage={(r['symbol'],r['adjustment_mode']):r for r in csv.DictReader(f)}
    rows=[]
    for symbol,key in [('AAPL','APPLE:320193:common2020'),('MSFT','MICROSOFT:789019:common2020')]:
        yahoo=BOARD/'核查/OSAP_High52_2026-11-30'/(symbol+'_daily.csv')
        with yahoo.open() as f:independent={r['date'][:10]:r for r in csv.DictReader(f)}
        modes={}
        for mode in ['raw','split']:
            with (OLD/'raw/kibot'/mode/(symbol+'.csv')).open() as f:
                modes[mode]={datetime.strptime(r[0],'%m/%d/%Y').date().isoformat():r for r in csv.reader(f)}
        for day,y in sorted(independent.items()):
            if not '2019-01-01'<=day<='2020-12-31':continue
            raw=float(modes['raw'][day][1]);split=float(modes['split'][day][1]);yo=float(y['open'])
            factor=4 if symbol=='AAPL' and day<'2020-08-31' else 1
            nominal_yahoo=yo*factor
            rows.append(dict(symbol=symbol,class_episode_anchor_key=key,session_date=day,
              calendar_open_utc=bydate[day]['open'],calendar_close_utc=bydate[day]['close'],
              kibot_vendor_raw_open=raw,kibot_vendor_split_open=split,yahoo_split_basis_open=yo,
              official_split_quote_conversion_factor=factor,yahoo_nominal_equivalent_open=nominal_yahoo,
              raw_vs_independent_open_relative_difference=abs(raw-nominal_yahoo)/abs(nominal_yahoo),
              raw_open_numeric_valid=math.isfinite(raw) and raw>0,split_open_numeric_valid=math.isfinite(split) and split>0,
              yahoo_open_numeric_valid=math.isfinite(yo) and yo>0,
              kibot_raw_source_sha256=coverage[(symbol,'raw')]['sha256'],kibot_split_source_sha256=coverage[(symbol,'split')]['sha256'],
              yahoo_daily_source_path=str(yahoo.resolve()),
              historical_eligibility='F2_CLASS_OBSERVATION_ONLY_CONTINUOUS_PERIOD_NOT_CERTIFIED',
              opening_convention='Separate supplier first-print/auction definitions;do not resolve source disagreement by assuming equality',
              allowed_use='Real field/calendar/action interface verification only;not a replacement for approved historical universe or >=100 score sample'))
    output(ROOT/'derived/AAPL_MSFT_opening_inputs_2019_2020.csv',rows)
    # Recover actually acquired Microsoft original cash declarations and pay dates.
    ms=DATA/'历史纳斯达克资格与价格分段_2026-11-30/raw/MSFT_2020_10K.html'
    s=BeautifulSoup(ms.read_bytes(),'html.parser');tables=[]
    for t in s.find_all('table'):
        txt=re.sub(r'\s+',' ',t.get_text(' ',strip=True))
        if all(x in txt for x in ['Declaration Date','Record Date','Payment Date','Fiscal Year 2020','Fiscal Year 2019']):tables.append(txt)
    table=min(tables,key=len)
    d=r'([A-Z][a-z]+ \d{1,2}, \d{4})'
    declarations=[]
    for m in re.finditer(d+' '+d+' '+d+r' \$?\s*(\d+\.\d+)',table):
        dates=[datetime.strptime(m.group(i),'%B %d, %Y').date().isoformat() for i in [1,2,3]]
        declarations.append(dict(symbol='MSFT',announcement_date=dates[0],record_date=dates[1],payable_date=dates[2],
           cash_nominal_USD=float(m.group(4)),source_path=str(ms.resolve()),source_sha256=hashlib.sha256(ms.read_bytes()).hexdigest(),
           source_acceptance_utc='2020-07-31T00:44:46.000Z',ex_dividend_date=None,
           original_amount_unit='USD per common share;table corporate aggregate amount in millions not used',
           scope='Fiscal2019/2020 declarations from actual10K;not complete2010-2025history;payable not actual receipt'))
    assert len(declarations)==8,len(declarations)
    output(ROOT/'derived/MSFT_2019_2020_original_dividend_declarations.csv',declarations)
    report=dict(opening_field_rows=len(rows),calendar_rows=len(calendar),rows_by_symbol={sym:sum(r['symbol']==sym for r in rows) for sym in ['AAPL','MSFT']},
                MSFT_actual_original_declarations=len(declarations),
                numeric_open_failures={k:sum(not r[k] for r in rows) for k in ['raw_open_numeric_valid','split_open_numeric_valid','yahoo_open_numeric_valid']},
                open_difference_diagnostic={sym:dict(max_relative_difference=max(r['raw_vs_independent_open_relative_difference'] for r in rows if r['symbol']==sym),
                   days_above_0_001=sum(r['symbol']==sym and r['raw_vs_independent_open_relative_difference']>.001 for r in rows)) for sym in ['AAPL','MSFT']},
                calendar_provenance=str(OLD/'derived/calendar_provenance.json'),
                calendar_scope='AcceptedF1 XNAS aliasesXNYS schedule;does not certify stock-level trading permission',
                wealth_label_rows_computed=0,return_or_terminal_values_filled=0)
    (ROOT/'derived/opening_input_summary.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(report,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
