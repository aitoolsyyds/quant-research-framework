"""Numeric checks per field and calendar year; never certify identities by price."""
import argparse
from collections import defaultdict
import csv
from datetime import datetime
import fcntl
import json
import math
import gzip
import shutil
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from acquire import ROOT,now,sha

PROJECT = ROOT.parents[2]
sys.path.insert(0, str(PROJECT / "tools"))
from quant_results_volume import ROOT as RESULTS_ROOT, require_external_output


def price_manifest():
    allrows=[json.loads(x) for x in (ROOT/'price_manifest.jsonl').read_text().splitlines()]
    return {(r['symbol'],r['adjustment_mode']):r for r in allrows}


def read_reuse_cache(reuse_cache, latest):
    cache = json.loads(Path(reuse_cache).read_text())
    for pathkey, hashkey in [('date_path', 'date_sha256'), ('year_path', 'year_sha256')]:
        if sha(Path(cache[pathkey])) != cache[hashkey]:
            raise ValueError('immutable QA cache hash mismatch')
    with open(cache['year_path']) as stream:
        years = list(csv.DictReader(stream))
    keys = set()
    for row in years:
        key = (row['symbol'], row['adjustment_mode'])
        current = latest.get(key)
        if not current or current['status'] != 'downloaded' or current['sha256'] != row['source_sha256']:
            raise ValueError('cache source is missing or revised; refuse blind reuse')
        keys.add(key)
    date_rows = sum(int(row['rows']) for row in years)
    if len(keys) != cache['expected_series'] or date_rows != cache['expected_date_rows']:
        raise ValueError('cache scope count mismatch')
    return Path(cache['date_path']), years, keys, date_rows


def run(symbols=None, reuse_cache=None):
    if reuse_cache and symbols:
        raise ValueError('snapshot reuse requires the full declared source set')
    logical = ROOT / "derived"
    external = RESULTS_ROOT / logical.relative_to(PROJECT)
    suffix = "_selected" if symbols else ""
    names = (f"field_year_quality{suffix}.csv", f"date_field_quality{suffix}.csv.gz",
             f"field_year_quality{suffix}.summary.json")
    outputs = tuple(external / name for name in names)
    lock_path = external / ".field_audit.lock"
    require_external_output(external, lock_path, *outputs)
    external.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        require_external_output(external, lock_path, *outputs)
        for output in outputs:
            alias = logical / output.name
            if (alias.exists() or alias.is_symlink()) and alias.resolve() != output:
                raise ValueError(f"Existing output must be migrated before reuse: {alias}")
        with TemporaryDirectory(dir=external, prefix=".field_audit-") as temporary:
            directory = Path(temporary)
            staged = tuple(directory / name for name in names)
            summary = calculate(symbols, reuse_cache, staged, logical)
            require_external_output(*staged, *outputs)
            for source, output in zip(staged, outputs):
                source.replace(output)
        for output in outputs:
            alias = logical / output.name
            if not alias.is_symlink():
                alias.symlink_to(output)
    print(summary, flush=True)


def calculate(symbols, reuse_cache, staged, logical):
    latest = price_manifest()
    fields=['symbol','adjustment_mode','year','rows','first_session','last_session',
            'invalid_open','invalid_high','invalid_low','invalid_close',
            'invalid_volume','zero_volume','invalid_ohlc_order',
            'source_sha256','identity_status','publication_time_status']
    count=0;series=0;date_rows=0;reused_series=0;oldyears=[];reusekeys=set()
    yearpart, datepart, summary_path = staged
    if reuse_cache:
        previous_dates, oldyears, reusekeys, date_rows = read_reuse_cache(reuse_cache, latest)
        reused_series=len(reusekeys)
        shutil.copyfile(previous_dates, datepart)
    datefields=['symbol','adjustment_mode','session_date','open_numeric_valid','high_numeric_valid',
                'low_numeric_valid','close_numeric_valid','volume_numeric_valid','ohlc_order_valid',
                'reason_codes','source_sha256']
    with yearpart.open('w') as out, gzip.open(datepart,'at' if reuse_cache else 'wt',newline='') as dateout:
        writer=csv.DictWriter(out,fields);writer.writeheader()
        writer.writerows(oldyears);count+=len(oldyears);series+=reused_series
        datewriter=csv.DictWriter(dateout,datefields)
        if not reuse_cache:datewriter.writeheader()
        for rec in latest.values():
            if rec['status']!='downloaded' or (symbols and rec['symbol'] not in symbols):continue
            if (rec['symbol'],rec['adjustment_mode']) in reusekeys:continue
            series+=1;years=defaultdict(lambda:defaultdict(int))
            with open(rec['path']) as f:
                for row in csv.reader(f):
                    d=datetime.strptime(row[0],'%m/%d/%Y').date().isoformat()
                    values=list(map(float,row[1:]));year=d[:4];r=years[year];r['rows']+=1
                    datecheck=dict(symbol=rec['symbol'],adjustment_mode=rec['adjustment_mode'],session_date=d,source_sha256=rec['sha256'])
                    reasons=[]
                    r['first_session']=min(r.get('first_session',d),d);r['last_session']=max(r.get('last_session',d),d)
                    for name,val in zip(['open','high','low','close'],values[:4]):
                        r['invalid_'+name]+=not (math.isfinite(val) and val>0)
                        datecheck[name+'_numeric_valid']=int(math.isfinite(val) and val>0)
                        if not datecheck[name+'_numeric_valid']:reasons.append(name+'_nonpositive_or_nonfinite')
                    v=values[4];r['invalid_volume']+=not(math.isfinite(v) and v>=0 and v.is_integer());r['zero_volume']+=v==0
                    datecheck['volume_numeric_valid']=int(math.isfinite(v) and v>=0 and v.is_integer())
                    if not datecheck['volume_numeric_valid']:reasons.append('volume_negative_nonfinite_or_fractional')
                    if v==0:reasons.append('zero_volume_source_value')
                    o,h,l,c=values[:4];r['invalid_ohlc_order']+=not(l<=min(o,c)<=max(o,c)<=h)
                    datecheck['ohlc_order_valid']=int(l<=min(o,c)<=max(o,c)<=h)
                    if not datecheck['ohlc_order_valid']:reasons.append('ohlc_order_conflict')
                    datecheck['reason_codes']=';'.join(reasons)
                    datewriter.writerow(datecheck)
                    date_rows+=1
            for year,data in sorted(years.items()):
                writer.writerow(dict(data,symbol=rec['symbol'],adjustment_mode=rec['adjustment_mode'],year=year,
                    source_sha256=rec['sha256'],identity_status='WAIT_SECURITY_LIFETIME_AND_QUALIFICATION',
                    publication_time_status='SESSION_DATE_ONLY_VENDOR_RELEASE_NOT_RECONSTRUCTED'))
                count+=1
    summary=dict(as_of_utc=now(),algorithm_version=1,series=series,reused_series=reused_series,
                 newly_scanned_series=series-reused_series,date_rows=date_rows,reuse_cache_path=reuse_cache,
                 field_year_rows=count,path=str(logical / yearpart.name),date_quality_path=str(logical / datepart.name),
                 interpretation='Numeric syntax only. OHL anomalies do not automatically reject valid close for close-based uses. Valid close still needs identity, adjustment/action and independent truth checks.')
    summary_path.write_text(json.dumps(summary,indent=2))
    return summary


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--symbols');p.add_argument('--reuse-cache');a=p.parse_args()
    run(a.symbols.split(',') if a.symbols else None,a.reuse_cache)
