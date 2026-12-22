"""Projected SQL verification against the new Parquet candidate only."""
from collections import Counter
import json
from pathlib import Path
import sys

import duckdb

H=Path(__file__).resolve().parent
KEY='SHARADAR:107345'


def main():
    folder=H/'candidate_v1'
    receipt=json.loads((folder/'verify_result.json').read_bytes())
    assert receipt['mismatches']==0 and receipt['keys']==419580
    market=str(folder/'buckets/bucket=*/facts.parquet')
    one=str(folder/'buckets'/f'bucket={int(KEY.split(":")[1])%64:02d}'/'facts.parquet')
    c=duckdb.connect(database=':memory:',config={'threads':2})
    by_state=dict(c.execute('SELECT state, count(*) FROM read_parquet(?) GROUP BY state',[market]).fetchall())
    assert by_state==receipt['states']
    key_cols='security_id, period_id, source_id, state, raw_numerator, raw_denominator, unit_basis, latest_input_available_at'
    key_rows=c.execute(f'SELECT {key_cols} FROM read_parquet(?) WHERE security_id=? AND period_id=? ORDER BY source_id',
       [one,KEY,'202012']).fetchall()
    assert len(key_rows)==len({row[2] for row in key_rows})==162
    assert all(isinstance(row[4],str) and isinstance(row[5],str) for row in key_rows if row[3]=='FINITE')
    filt=c.execute('SELECT count(*) FROM read_parquet(?) WHERE security_id=? AND period_id=? AND state=?',
       [one,KEY,'202012','FINITE']).fetchone()[0]
    states=dict(Counter(r[3] for r in key_rows))
    assert filt==states.get('FINITE',0)
    assert c.execute('SELECT count(*) FROM read_parquet(?) WHERE actual_published_at IS NOT NULL OR actual_available_at IS NOT NULL',
       [market]).fetchone()[0]==0
    op=dict(status='D107_REAL_PROJECTED_DUCKDB_QUERIES_PASS',duckdb_version=duckdb.__version__,
      projection_fields=key_cols,projected_lookup_key=[KEY,'202012'],projected_rows=len(key_rows),
      projected_states=states,full_states=by_state,original_parquet_or_old_payload_opens=0)
    with (H/'sql_query_receipt.json').open('x') as f:json.dump(op,f,ensure_ascii=False,indent=2)
    print('D107_QUERIES',len(key_rows),sum(by_state.values()),duckdb.__version__)

if __name__=='__main__':
    main()
