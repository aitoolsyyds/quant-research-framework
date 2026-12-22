"""Compare pinned diagnostic releases. A comparison never grants a use."""
from datetime import datetime,timezone
from hashlib import sha256
import json

LINES=('long','short')
META={'batch_id','published_at','supersedes','fingerprint','lines','files','sources'}
def canonical(value):
    return json.dumps(value,allow_nan=False,sort_keys=True,separators=(',',':')).encode()
def difference(old,new):
    return sorted(k for k in old.keys()|new.keys()
                  if k not in old or k not in new or canonical(old[k])!=canonical(new[k]))
def changes(before,after,now=None):
    before_time=datetime.fromisoformat(before['published_at'])
    after_time=datetime.fromisoformat(after['published_at'])
    now=now or datetime.now(timezone.utc)
    if (before_time.utcoffset() is None or after_time.utcoffset() is None
        or not before_time<after_time<=now or before['batch_id']==after['batch_id']
        or after['supersedes']!=before['batch_id']):
        raise ValueError('invalid revision chain')
    common=set(difference(before,after))-META
    own={k:set() for k in LINES}
    for name in difference(before['files'],after['files']):
        if name in ('long.json','short.json'):own[name[:-5]].add('payload')
        else:common.add('shared_file')
    for source in difference(before['sources'],after['sources']):
        if source not in before['sources'] or source not in after['sources']:
            common.add('source_set')
        elif source.endswith('/月末诊断.parquet'):own['long'].add('monthly_source')
        elif source.endswith('/每日诊断.parquet'):own['short'].add('daily_source')
        else:common.add('shared_source')
    for line in difference(before['lines'],after['lines']):
        if line in own:
            own[line].add('definition_or_coverage')
        else:
            common.add('new_scope')
    if before['fingerprint']!=after['fingerprint'] and not common and not any(own.values()):
        common.add('unexplained_version')
    return {line:sorted(common|local) for line,local in own.items()}

def line_key(manifest,line):
    # Bind the specific approved line, linked shared prerequisites, and all use flags.
    if line not in LINES:raise ValueError('unknown line')
    other='short' if line=='long' else 'long'
    suffix='/每日诊断.parquet' if line=='long' else '/月末诊断.parquet'
    block={k:v for k,v in manifest.items() if k not in META}
    block['line']=line
    block['definition']=manifest['lines'][line]
    block['files']={k:v for k,v in manifest['files'].items() if k!=other+'.json'}
    block['sources']={k:v for k,v in manifest['sources'].items() if not k.endswith(suffix)}
    return sha256(canonical(block)).hexdigest()
