"""Small public French archive parser and role lookup; not a factor engine.
Production JKP role substitution and historical availability are not authorized here.
"""
import csv
import datetime as dt
import io
import re
import zipfile
from decimal import Decimal, InvalidOperation

SENTINELS = {Decimal('-99.99'), Decimal('-999')}

def parse_number(raw):
    text = raw.strip()
    if not text:
        return None, 'EMPTY'
    try:
        value = Decimal(text)
    except InvalidOperation:
        return None, 'PARSE_ERROR'
    if not value.is_finite():
        return None, 'NONFINITE'
    if value in SENTINELS:
        return None, 'FRENCH_SENTINEL'
    return value / 100, 'VALID'

def read_public_archive(path, frequency):
    width = {'daily': 8, 'monthly': 6}[frequency]
    with zipfile.ZipFile(path) as z:
        members = z.namelist()
        if len(members) != 1 or not members[0].lower().endswith('.csv'):
            raise ValueError('Expected one pinned public CSV member')
        with z.open(members[0]) as binary:
            lines = io.TextIOWrapper(binary, encoding='utf-8-sig')
            records, header, preamble = {}, None, []
            for line_number, row in enumerate(csv.reader(lines), 1):
                row = [x.strip() for x in row]
                if row and row[0] == '' and 'Mkt-RF' in row:
                    if header is None:
                        header = row[1:]
                    continue
                if header is None:
                    preamble.append(row)
                    continue
                if not row or not re.fullmatch('[0-9]{%d}' % width, row[0]):
                    continue  # Explicitly exclude annual tables, copyright and blanks.
                key = row[0]
                dt.datetime.strptime(key + ('01' if width == 6 else ''), '%Y%m%d')
                if len(row) != len(header) + 1 or key in records:
                    raise ValueError('Duplicate period or malformed row width')
                values, quality = {}, {}
                for name, raw in zip(header, row[1:]):
                    values[name], quality[name] = parse_number(raw)
                records[key] = dict(values=values, quality=quality,
                                    raw=dict(zip(header, row[1:])), source_line=line_number)
    if not records:
        raise ValueError('No data parsed')
    if list(records) != sorted(records):
        raise ValueError('Source periods not monotonically increasing')
    return dict(member=members[0], frequency=frequency, columns=header, preamble=preamble, rows=records)

def role_lookup(parsed, day, role, *, purpose, use):
    if purpose != 'retrospective_covariate_qc':
        raise ValueError('Only data QA: no invented historical published/available clock')
    if use not in ['DATE_VALIDITY_MASK', 'NUMERIC_COVARIATE_QA']:
        raise ValueError('Explicit supported data use required')
    if parsed.get('frequency') != 'daily':
        raise ValueError('This role lookup is daily only; monthly RF is a distinct version')
    dt.date.fromisoformat(day)
    if not re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', day):
        raise ValueError('Canonical date required')
    # Deliberately no mktrf/mkt_vw_exc aliases: author panel identity is different.
    columns = {'FRENCH_MARKET_EXCESS': ['Mkt-RF'], 'FRENCH_RF_DAILY': ['RF'],
               'FRENCH_FF3': ['Mkt-RF', 'SMB', 'HML'],
               'FRENCH_FF5': ['Mkt-RF', 'SMB', 'HML', 'RMW', 'CMA']}
    if role not in columns:
        raise ValueError('Unsupported role; JKP author panels require separate binding')
    needed = columns[role]
    row = parsed['rows'].get(day.replace('-', ''))
    missing = [c for c in needed if row is None or row['values'].get(c) is None]
    return dict(status='MISSING_PUBLIC_ROLE' if missing else 'PUBLIC_DATA_QA_ONLY',
                values=({c: None if row is None else row['values'].get(c) for c in needed}
                        if use == 'NUMERIC_COVARIATE_QA' else None),
                use=use, date_valid=not missing,
                missing_columns=missing, source_line=None if row is None else row['source_line'],
                unit='dimensionless_simple_return_fraction',
                actual_published_available_at=None, actual_vendor_available_at=None,
                production_use_approved=False)
