"""Describe the delivered snapshot without asserting historical universe acceptance."""
import csv
import io
import json
from pathlib import Path
import zipfile
import duckdb

ROOT = Path(__file__).resolve().parent
db = duckdb.connect()
db.execute("SET memory_limit='1GB'")
db.execute('SET threads=2')
for table in ['tickers', 'actions', 'fundamentals', 'stocks']:
    path = str(ROOT / 'clean' / (table + '.parquet')).replace("'", "''")
    db.execute('CREATE VIEW ' + table + " AS SELECT * FROM read_parquet('" + path + "')")

def records(query):
    result = db.execute(query)
    names = [x[0] for x in result.description]
    return [dict(zip(names, row)) for row in result.fetchall()]

summary = {
    'scope': 'Vendor full-history bulk snapshot, not yet accepted as complete historical Nasdaq common-equity universe',
    'current_metadata_only': records('SELECT category,exchange,isdelisted,count(*) records FROM tickers WHERE "table"=\'stocks\' GROUP BY ALL ORDER BY records DESC'),
    'action_types': records('SELECT action,count(*) records,min(date) first_date,max(date) last_date FROM actions GROUP BY action ORDER BY records DESC'),
    'financial_dimensions': records('SELECT dimension,count(*) records,min(date) first_date,max(date) last_date FROM fundamentals GROUP BY dimension ORDER BY dimension'),
    'historical_exchange_action_samples': records("SELECT * FROM actions WHERE action IN ('exchangefrom','exchangeto') ORDER BY date,ticker,action LIMIT 30"),
    'acquisition_action_samples': records("SELECT * FROM actions WHERE action IN ('acquisitioncash','acquisitionstock','acquisitionelectcash','acquisitionelectstock') ORDER BY date DESC,ticker LIMIT 20"),
    'share_class_examples': records("SELECT * FROM tickers WHERE \"table\"='stocks' AND ticker IN ('GOOG','GOOGL','FB','META','MSFT','TWTR') ORDER BY ticker"),
    'early_prices': records("SELECT ticker,date,open,close,closeunadj,closeadj,volume FROM stocks WHERE ticker='MSFT' AND date BETWEEN '2010-01-04' AND '2010-01-08' ORDER BY date"),
    'as_reported_examples': records("SELECT ticker,dimension,date,reportperiod,calendardate,assets,lastupdated FROM fundamentals WHERE ticker='MSFT' AND dimension='ARY' AND date BETWEEN '2009-01-01' AND '2011-12-31' ORDER BY date")
}
(ROOT / 'coverage_samples.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2))
with zipfile.ZipFile(ROOT / 'raw/descriptions.zip') as z:
    (ROOT / 'field_dictionary.csv').write_bytes(z.read('descriptions.csv'))
print(json.dumps({'actions':len(summary['action_types']),'financial_dimensions':len(summary['financial_dimensions']),'metadata_groups':len(summary['current_metadata_only'])}))
