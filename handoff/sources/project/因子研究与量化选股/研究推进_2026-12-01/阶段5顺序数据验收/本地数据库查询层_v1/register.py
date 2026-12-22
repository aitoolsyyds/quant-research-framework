"""Register explicit immutable file lists. No fact imports, directory globs or cleanup."""
import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
import duckdb
sys.dont_write_bytecode = True
P = Path(__file__).resolve().parent
VERSION = 'local-duckdb-query.1'

def qi(s):
    return '"' + s.replace('"', '""') + '"'

def qs(s):
    return "'" + str(s).replace("'", "''") + "'"

def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()

def unchanged(b, hashed=False):
    p = Path(b['path'])
    if not p.is_file() or p.stat().st_size != b['bytes']:
        raise ValueError('FILE_BINDING_CHANGED: ' + str(p))
    if 'mtime_ns' in b and p.stat().st_mtime_ns != b['mtime_ns']:
        raise ValueError('FILE_MTIME_CHANGED: ' + str(p))
    if hashed and sha(p) != b['sha256']:
        raise ValueError('SMALL_BINDING_HASH_CHANGED: ' + str(p))

def scan(files, extra=''):
    return 'read_parquet([' + ','.join(qs(f['path']) for f in files) + '], union_by_name=true' + extra + ')'

def build(target):
    if target.exists():
        raise FileExistsError('Target exists; preserve it and use an explicitly new --database path')
    plan = json.loads((P / 'registration_plan.json').read_text())
    allfiles = list(plan['raw'].values()) + plan['typed_stock']['mapped'] + [plan['typed_stock']['quarantine']]
    allfiles += [plan['candidate_identity'][k] for k in ('ordinary_overlay', 'preseparation')]
    for f in allfiles:
        unchanged(f)
    for f in (plan['typed_stock']['manifest'], plan['candidate_identity']['G2_acceptance'], plan['candidate_identity']['relations'], plan['native_reference'], plan['dictionary_binding']):
        unchanged(f, True)
    # A generation is pinned. A completion later never silently changes this database.
    unchanged(plan['A']['catalog_binding'], True)
    for entry in plan['A']['cleaned'].values():
        unchanged(entry['state_binding'], True)
        for f in entry['parts']:
            unchanged(f)
    con = duckdb.connect(str(target))
    con.execute("SET threads=2; SET memory_limit='1GB'; SET TimeZone='UTC'")
    sqls = []
    con.execute('BEGIN')
    try:
        for s in ('meta', 'raw', 'typed', 'candidate', 'reference', 'cleaned', 'cleaned_qa', 'exact_source'):
            con.execute('CREATE SCHEMA ' + qi(s))
        con.execute('CREATE TABLE meta.tables(namespace VARCHAR, name VARCHAR, status VARCHAR, footer_rows BIGINT, scope VARCHAR, source_binding VARCHAR)')
        con.execute('CREATE TABLE meta.columns(namespace VARCHAR, table_name VARCHAR, name VARCHAR, source_type VARCHAR, sql_type VARCHAR, status VARCHAR, unit VARCHAR, description VARCHAR, reference VARCHAR)')
        con.execute('CREATE TABLE meta.files(namespace VARCHAR, table_name VARCHAR, path VARCHAR, footer_rows BIGINT, bytes BIGINT, mtime_ns BIGINT, evidence VARCHAR)')
        con.execute('CREATE TABLE meta.build(version VARCHAR, built_at_utc VARCHAR, duckdb_version VARCHAR, plan_sha256 VARCHAR, A_catalog_sha256 VARCHAR, policy VARCHAR)')
        con.execute('INSERT INTO meta.build VALUES (?,?,?,?,?,?)', [VERSION, datetime.now(timezone.utc).isoformat(), duckdb.__version__, sha(P/'registration_plan.json'), plan['A']['catalog_binding']['sha256'], plan['exact_type_policy']])
        descriptions = {(r['table'], r['field']): r for r in plan['field_dictionary']}

        def view(ns, name, select, files, status, rows, scope, fields=None):
            statement = 'CREATE VIEW ' + qi(ns) + '.' + qi(name) + ' AS ' + select
            con.execute(statement)
            sqls.append(statement + ';')
            con.execute('INSERT INTO meta.tables VALUES (?,?,?,?,?,?)', [ns, name, status, rows, scope, json.dumps([f['path'] for f in files], ensure_ascii=False)])
            for f in files:
                con.execute('INSERT INTO meta.files VALUES (?,?,?,?,?,?,?)', [ns, name, f['path'], f.get('rows'), f['bytes'], f.get('mtime_ns'), 'registration_plan.json; existing hashes reused, no GB rehash'])
            source = {f['name']: f for f in (fields or [])}
            for row in con.execute('DESCRIBE ' + qi(ns) + '.' + qi(name)).fetchall():
                col, typ = row[:2]
                src = source.get(col, {})
                desc = descriptions.get((name, col), {})
                unsupported = (src.get('decimal_precision') or 0) > 38
                con.execute('INSERT INTO meta.columns VALUES (?,?,?,?,?,?,?,?,?)', [ns, name, col, src.get('arrow_type'), typ, 'UNSUPPORTED_EXACT_SQL_TYPE' if unsupported else status, desc.get('unit'), desc.get('description'), plan['dictionary_binding']['path']])

        for t, f in plan['raw'].items():
            cols = ','.join(qi(x['name']) for x in f['fields'])
            view('raw', t, 'SELECT ' + cols + ' FROM ' + scan([f]), [f], 'RAW_ARCHIVE_NOT_TYPED', f['rows'], 'Original string tokens; no availability or cleaning certification', f['fields'])
        mapped = plan['typed_stock']['mapped']
        q = plan['typed_stock']['quarantine']
        fields = mapped[0]['fields']
        names = [f['name'] for f in fields]
        cols = ','.join(qi(n) for n in names)
        timing = ",available_at AS assumed_available_at, CAST(NULL AS TIMESTAMPTZ) AS verified_published_at, 'ASSUMED_NEXT_SESSION_CLOSE' AS availability_kind,filename AS source_part_path"
        scope = 'Existing B float64 snapshot; permanent class ID; available_at is assumed, not verified publication; units in registration_plan typed_stock.units'
        view('typed', 'stocks_mapped', 'SELECT ' + cols + timing + ' FROM ' + scan(mapped, ', filename=true'), mapped, 'EXISTING_TYPED_BOUND', sum(f['rows'] for f in mapped), scope, fields)
        view('typed', 'stocks_quarantine', 'SELECT ' + cols + ',quarantine_reason' + timing + ' FROM ' + scan([q], ', filename=true'), [q], 'IDENTITY_QUARANTINE_SOURCE_FACTS_RETAINED', q['rows'], scope, q['fields'])
        commoncols = cols + ',assumed_available_at,verified_published_at,availability_kind,source_part_path'
        view('typed', 'stocks_all_source', 'SELECT ' + commoncols + ",CAST(NULL AS VARCHAR) AS quarantine_reason FROM typed.stocks_mapped UNION ALL SELECT " + commoncols + ',quarantine_reason FROM typed.stocks_quarantine', mapped + [q], 'SOURCE_COMPLETE_NO_OVERLAY_APPEND', sum(f['rows'] for f in mapped) + q['rows'], scope, fields)
        # Candidate namespace deliberately exposes identity/provenance only, no duplicate price facts.
        for key, name, selected in (
            ('ordinary_overlay', 'ordinary_stock_identity', ['source_row_id','source_ticker','ticker','date','permaticker','security_id','ordinary_start','mapping_basis','mapping_confirmed_in_fixed_snapshot','ordinary_observation_ready']),
            ('preseparation', 'preseparation_identity', ['source_row_id','source_ticker','ticker','date','candidate_permaticker','ordinary_start','missing_reason'])):
            f = plan['candidate_identity'][key]
            view('candidate', name, 'SELECT ' + ','.join(qi(x) for x in selected) + ' FROM ' + scan([f]), [f], 'IDENTITY_SUPPLEMENT_NOT_NEW_FACTS', f['rows'], 'Snapshot identity proof; does not establish historic public availability or ordinary eligibility before separation', f['fields'])
        master = plan['native_reference']
        view('reference', 'native_security_snapshot', 'SELECT * FROM read_csv(' + qs(master['path']) + ",header=true,all_varchar=true,nullstr='')", [master], 'FIXED_SNAPSHOT_REFERENCE_NOT_HISTORICAL_MEMBERSHIP', None, 'Use exact permaticker AND ticker for explicit class context only; no issuer widening')
        for t, e in plan['A']['pending'].items():
            con.execute('INSERT INTO meta.tables VALUES (?,?,?,?,?,?)', ['cleaned', t, e['status'], None, e['reason'], None])
        for t, e in plan['A']['cleaned'].items():
            fields = e['parts'][0]['fields']
            expressions = []
            for f in fields:
                n = f['name']
                if (f.get('decimal_precision') or 0) > 38:
                    expressions.append('CAST(error(' + qs('UNSUPPORTED_EXACT_SQL_TYPE: ' + t + '.' + n + '; use original raw string or A Arrow Decimal256 reader') + ') AS VARCHAR) AS ' + qi(n))
                else:
                    expressions.append(qi(n))
            expressions.extend(['CAST(NULL AS TIMESTAMPTZ) AS verified_published_at', 'CAST(NULL AS TIMESTAMPTZ) AS available_at'])
            view('cleaned', t, 'SELECT ' + ','.join(expressions) + ' FROM ' + scan(e['parts']), e['parts'], 'A_COMMITTED_PHYSICAL_G1_NOT_PIT_ELIGIBILITY', e['source_rows'], 'A normalized physical facts only; row_issue_mask excludes global key overlay; consult cleaned_qa key_flags and issues. No purpose eligibility or signal time implied.', fields)
            root = Path(plan['A']['production_root'])
            for suffix, refs in [('issues', [p['issues'] for p in e['committed_refs']]), ('key_flags', [e['global_key_flags']])]:
                files = [{**r, 'path': str(root/r['path'])} for r in refs]
                for f in files:
                    unchanged(f, True)
                view('cleaned_qa', t + '_' + suffix, 'SELECT * FROM ' + scan(files), files, 'A_COMMITTED_QA_SIDECAR', None, 'A sidecar; join by parquet_physical_ordinal using explicit selected columns')
            if any((f.get('decimal_precision') or 0) > 38 for f in fields):
                f = plan['raw'][t]
                view('exact_source', t, 'SELECT ' + ','.join(qi(x['name']) for x in f['fields']) + ',file_row_number AS parquet_physical_ordinal FROM ' + scan([f], ', file_row_number=true'), [f], 'EXACT_ORIGINAL_STRING_NOT_NORMALIZED_DECIMAL', f['rows'], 'Source strings only; original missing tokens preserved; consult A Arrow reader for normalized values and QC', f['fields'])
        # Units are copied from the signed source contracts, never inferred from SQL type.
        for group, unit in plan['typed_stock']['units'].items():
            for name in group.split('/'):
                con.execute("UPDATE meta.columns SET unit=?,reference=? WHERE namespace='typed' AND name=?", [unit, plan['typed_stock']['manifest']['path'], name])
        con.execute("UPDATE meta.columns SET status='ASSUMED_NEXT_SESSION_CLOSE_NOT_VERIFIED', description=? WHERE namespace='typed' AND name IN ('available_at','assumed_available_at')", [plan['typed_stock']['units']['availability']])
        con.execute('CREATE TABLE meta.A_field_contracts(table_name VARCHAR, field_name VARCHAR, contract_json VARCHAR, state_reference VARCHAR)')
        for t, entry in plan['A']['cleaned'].items():
            for f in entry['spec']['fields']:
                con.execute('INSERT INTO meta.A_field_contracts VALUES (?,?,?,?)', [t,f['name'],json.dumps(f,ensure_ascii=False),entry['state_binding']['path']])
                con.execute("UPDATE meta.columns SET unit=?,description=?,reference=? WHERE namespace='cleaned' AND table_name=? AND name=?", [f['normalized_unit'],f.get('unit_role'),entry['state_binding']['path'],t,f['name']])
        con.execute('COMMIT')
    except Exception:
        con.execute('ROLLBACK')
        con.close()
        raise
    con.execute('CHECKPOINT')
    con.close()
    (P/'registered_views.sql').write_text('\n\n'.join(sqls) + '\n')
    print(json.dumps({'database': str(target), 'bytes': target.stat().st_size, 'version': VERSION, 'status': 'CREATED_PENDING_INDEPENDENT_VALIDATION'}, ensure_ascii=False))

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--database', type=Path, default=P/'research.duckdb')
    build(parser.parse_args().database.resolve())
