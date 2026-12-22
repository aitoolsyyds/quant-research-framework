"""Offline reference-table shapes/units, without converting them into predictors."""
import csv
import io
import json
import zipfile
from acquire import ROOT,sha


def run():
    result=[]
    for path in sorted((ROOT/'raw/references').glob('*.zip')):
        with zipfile.ZipFile(path) as z:
            assert z.testzip() is None
            member=next(n for n in z.namelist() if n.lower().endswith('.csv'))
            text=z.read(member).decode('utf-8-sig')
        frequency='daily' if 'daily' in path.name else 'weekly' if 'weekly' in path.name else 'monthly'
        n=6 if frequency=='monthly' else 8
        rows=[r for r in csv.reader(io.StringIO(text)) if r and r[0].strip().isdigit() and len(r[0].strip())==n]
        labels=[r[0].strip() for r in rows]
        names=['Mom'] if 'Momentum' in path.name else ['Mkt-RF','SMB','HML','RMW','CMA','RF'] if '5_Factors' in path.name else ['Mkt-RF','SMB','HML','RF']
        result.append(dict(path=str(path),sha256=sha(path),member=member,crc_status='PASS',frequency=frequency,
            fields=['period_label']+names,rows=len(rows),first_period=min(labels),last_period=max(labels),
            source_missing_sentinel_cells=sum(x.strip() in ['-99.99','-999'] for r in rows for x in r[1:]),
            units='percent period returns; divide by100 exactly once for decimal returns',available_at=None,
            vintage_status='current research-return snapshot; revision history and historical releases not reconstructed',
            scope='broad US author factors, not Nasdaq-only or our stock universe',
            license_status='official freely downloadable research series; additional redistribution rights not verified'))
    path=ROOT/'raw/references/FRED_DGS10_DTB3.csv'
    with path.open() as f:rows=list(csv.DictReader(f))
    series={}
    for key in ['DGS10','DTB3']:
        values=[r for r in rows if r[key] not in ['', '.']]
        series[key]=dict(valid_observations=len(values),missing=len(rows)-len(values),
                         first_nonmissing_date=values[0]['observation_date'],last_nonmissing_date=values[-1]['observation_date'])
    result.append(dict(path=str(path),sha256=sha(path),rows=len(rows),fields=list(rows[0]),
        first_date=rows[0]['observation_date'],last_date=rows[-1]['observation_date'],series_coverage=series,
        frequency='daily date rows with explicit missing observations',
        units='percent per annum; DGS10 investment basis, DTB3 discount basis; neither is a daily holding return',
        available_at=None,vintage_status='current revised history; not PIT; do not ffill as prediction input',
        source='Board of Governors H15 via FRED',license_status='public domain citation requested per FRED series tags'))
    (ROOT/'derived/reference_quality.json').write_text(json.dumps(result,indent=2))
    print('PASS',len(result),'reference files',series,flush=True)


if __name__=='__main__':run()
