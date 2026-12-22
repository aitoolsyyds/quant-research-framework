"""Validate each original ZIP and write exact-row-deduplicated Parquet tables."""
import csv
import hashlib
import io
import json
from pathlib import Path
import shutil
import tempfile
import zipfile

import duckdb

ROOT = Path(__file__).resolve().parent
CLEAN = ROOT / 'clean'
CLEAN.mkdir(exist_ok=True)
KEYS = json.loads((ROOT / 'primary_keys.json').read_text())
MANIFEST = json.loads((ROOT / 'download_manifest.json').read_text())


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def audit_table(item):
    table = item['table']
    result_path = CLEAN / (table + '.audit.json')
    output = CLEAN / (table + '.parquet')
    if result_path.exists() and output.exists():
        result = json.loads(result_path.read_text())
        if result.get('source_sha256') == item['sha256']:
            print(json.dumps({'table': table, 'status': 'REUSED'}), flush=True)
            return result
    source = ROOT / 'raw' / (table + '.zip')
    digest = hashlib.file_digest(source.open('rb'), 'sha256').hexdigest()
    if digest != item['sha256']:
        raise ValueError('SOURCE_HASH_MISMATCH: ' + table)
    with tempfile.TemporaryDirectory(dir=ROOT / 'environment') as temp:
        temp = Path(temp)
        local_csv = temp / (table + '.csv')
        with zipfile.ZipFile(source) as archive:
            names = archive.namelist()
            if names != [table + '.csv']:
                raise ValueError('UNEXPECTED_ZIP_MEMBERS: ' + table)
            with archive.open(names[0]) as inp, local_csv.open('wb') as out:
                shutil.copyfileobj(inp, out, 4 * 1024**2)
        # Reading to EOF verifies the original ZIP's CRC; CSV parser remains strict.
        db = duckdb.connect(str(temp / 'audit.duckdb'))
        db.execute("SET memory_limit='2GB'")
        db.execute('SET threads=4')
        db.execute('SET preserve_insertion_order=true')
        db.execute("CREATE TABLE source AS SELECT * FROM read_csv(?, header=true, all_varchar=true, nullstr='__SHARADAR_NULL_SENTINEL_NOT_PRESENT__', strict_mode=true)", [str(local_csv)])
        columns = [r[0] for r in db.execute('DESCRIBE source').fetchall()]
        rows = db.execute('SELECT count(*) FROM source').fetchone()[0]
        db.execute('CREATE TABLE unique_rows AS SELECT DISTINCT * FROM source')
        unique = db.execute('SELECT count(*) FROM unique_rows').fetchone()[0]
        keys = KEYS[table]
        key_expr = ','.join(map(quote, keys))
        conflicts = db.execute('SELECT count(*),coalesce(sum(n),0) FROM (SELECT count(*) n FROM unique_rows GROUP BY ' + key_expr + ' HAVING count(*)>1)').fetchone()
        missing = db.execute('SELECT count(*) FROM unique_rows WHERE ' + ' OR '.join(quote(k) + " IS NULL OR " + quote(k) + "=''" for k in keys)).fetchone()[0]
        dates = {}
        for name in ['date', 'reportperiod', 'calendardate', 'firstpricedate', 'lastpricedate']:
            if name in columns:
                dates[name] = db.execute('SELECT min(' + quote(name) + '),max(' + quote(name) + ') FROM unique_rows WHERE try_cast(' + quote(name) + ' AS DATE) IS NOT NULL').fetchone()
        # Preserve all source strings and revisions. No numeric normalization or eligibility filtering.
        db.execute('COPY unique_rows TO ? (FORMAT PARQUET, COMPRESSION ZSTD)', [str(output)])
        db.close()
    result = {'table': table, 'source_sha256': digest, 'source_zip_crc_verified': True,
              'strict_csv_parse': True, 'rows_before': rows, 'rows_after': unique,
              'exact_duplicate_rows_removed': rows - unique, 'primary_keys': keys,
              'conflicting_key_groups_preserved': conflicts[0], 'conflicting_key_rows_preserved': conflicts[1],
              'missing_key_rows': missing, 'columns': columns, 'date_ranges': dates,
              'parquet_bytes': output.stat().st_size,
              'parquet_sha256': hashlib.file_digest(output.open('rb'), 'sha256').hexdigest(),
              'normalization': 'All source fields retained as strings; exact parsed-row duplicates only; conflicts and revisions retained.'}
    result_path.write_text(json.dumps(result, ensure_ascii=False, indent=2))
    print(json.dumps({k: v for k, v in result.items() if k not in ('columns',)}, ensure_ascii=False), flush=True)
    return result


if __name__ == '__main__':
    results = [audit_table(x) for x in MANIFEST['tables']]
    result = {'tables': results, 'table_count': len(results),
              'rows_before': sum(x['rows_before'] for x in results),
              'rows_after': sum(x['rows_after'] for x in results),
              'exact_duplicate_rows_removed': sum(x['exact_duplicate_rows_removed'] for x in results),
              'status': 'STRUCTURAL_AUDIT_COMPLETE_DOMAIN_ACCEPTANCE_PENDING'}
    (ROOT / 'dedup_manifest.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))
