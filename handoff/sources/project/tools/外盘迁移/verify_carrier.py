"""Check the closed D-stage archive against its original receipt via the project entry."""
from contextlib import closing
from hashlib import file_digest
import json
from pathlib import Path
import sqlite3
import sys


def verify(path, target):
    if path.resolve(strict=True) != target:
        raise ValueError(path)
    for p in (path, target):
        if any(Path(str(p)+ext).exists() for ext in ('-shm','-wal','-journal')):
            raise ValueError('Database has live sidecars')
    receipt = json.loads((path.parent/'CARRIER_READY.json').read_text())
    with path.open('rb') as stream:
        expected = dict(path=str(path), bytes=path.stat().st_size,
                        sha256=file_digest(stream,'sha256').hexdigest())
    if expected != receipt['body']:
        raise ValueError('Source receipt does not match')
    counts = {'chunks':receipt['counts']['chunks'], 'physical':receipt['physical_rows'],
              'postings':receipt['chunk_postings'], 'part_receipts':receipt['counts']['parts']}
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
        db.execute('pragma temp_store=MEMORY')
        if db.execute('pragma integrity_check').fetchall()!=[('ok',)]:
            raise ValueError('SQLite integrity check failed')
        for table,count in counts.items():
            if db.execute('select count(*) from '+table).fetchone()!=(count,):
                raise ValueError(table)
    print(counts)


if __name__=='__main__':
    verify(*map(Path,sys.argv[1:]))
