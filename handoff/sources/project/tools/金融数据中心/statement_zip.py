"""Raw CSV replay for statement_checks. No SQL, candidate tables or alert indexes."""
import csv
import datetime
import io
import zipfile
from pathlib import Path

from center import check, guard, sha


def calculate(values):
    revenue, cost, gross, expense, operating, assets, debt, parent = values
    gross_gap = None if None in (gross, cost, revenue) else gross + cost - revenue
    operating_gap = None if None in (operating, expense, gross) else operating + expense - gross
    parent_gap = None if None in (assets, debt, parent) else assets - (debt + parent)
    return gross_gap, operating_gap, parent_gap


def export(item, digest, target):
    path = Path(item['path'])
    check(sha(path) == digest, 'raw file changed')
    guard(target, 2**30)
    seen = 0
    with zipfile.ZipFile(path) as z, target.open('x', newline='') as out:
        check(len(z.namelist()) == 1, 'archive member count')
        writer = csv.writer(out)
        writer.writerow(['ticker', 'dimension', 'date', 'reportperiod', 'gross_gap', 'operating_gap',
                         'parent_gap', 'blank_bits', 'date_issue', 'negative_assets'])
        with z.open(z.namelist()[0]) as raw:
            rows = csv.reader(io.TextIOWrapper(raw, encoding='utf-8-sig', newline=''), strict=True)
            columns = next(rows)
            check(columns == item['fields'], 'source columns')
            slots = [columns.index(c) for c in ('revenue','cor','gp','opex','opinc','assets','liabilities','equity')]
            keys = [columns.index(c) for c in ('ticker','dimension','date','reportperiod')]
            for seen, row in enumerate(rows, 1):
                if seen % 500000 == 0:
                    guard(target)
                check(len(row) == len(columns), 'CSV width')
                ticker, dim, date, period = (row[i] for i in keys)
                check(dim in {'ARQ','MRQ','ARY','MRY','ART','MRT'}, 'unexpected dimension')
                day, end = map(datetime.date.fromisoformat, (date, period))
                check(day.isoformat() == date and end.isoformat() == period, 'date serialization')
                issue = day != end if dim.startswith('MR') else day < end
                amounts = [int(row[i]) if row[i] else None for i in slots]
                bits = sum(2**i for i, value in enumerate(amounts) if value is None)
                writer.writerow([ticker, dim, date, period, *calculate(amounts), bits,
                                 int(issue), int(amounts[5] is not None and amounts[5] < 0)])
    check(sha(path) == digest, 'archive changed during read')
    return seen
