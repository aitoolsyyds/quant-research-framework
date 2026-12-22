"""Read completed monthly features without writes or outcome dependencies."""
from pathlib import Path
import hashlib
import json
import re
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent


def read_period(period_id, *, source_ids=None, columns=None, verify_hash=True):
    period=str(period_id)
    if not re.fullmatch(r'20\d{2}(0[1-9]|1[0-2])',period):raise ValueError('YYYYMM required')
    interface=json.loads((HERE/'consumer_interface.json').read_text())
    if interface['status']!='COMPLETE_READ_ONLY_PURE_FEATURES':raise ValueError('incomplete feature batch')
    config=HERE/'config.json'
    if hashlib.sha256(config.read_bytes()).hexdigest()!=interface['config_sha256']:raise ValueError('config binding changed')
    entries=[r for r in interface['files'] if r['period_id']==period]
    if len(entries)!=1:raise ValueError('period outside accepted batch')
    receipt=entries[0];path=Path(receipt['path'])
    if verify_hash and hashlib.sha256(path.read_bytes()).hexdigest()!=receipt['sha256']:raise ValueError('output binding changed')
    allowed=json.loads(config.read_text())['source_ids']
    if source_ids is not None and (not source_ids or not set(source_ids)<=set(allowed)):raise ValueError('unknown/empty source IDs')
    filters=None if source_ids is None else [('source_id','in',list(source_ids))]
    return pq.read_table(path,columns=columns,filters=filters).to_pandas()
