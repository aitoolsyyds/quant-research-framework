"""Split large files for the connector's observed 512 MiB input limit."""
import hashlib
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent
LIMIT = 480 * 1024**2


def prepare(kind):
    folder = ROOT / ('transport_' + kind)
    folder.mkdir(exist_ok=True)
    sources = sorted((ROOT / kind).glob('*.zip' if kind == 'raw' else '*.parquet'))
    records = []
    for source in sources:
        digest = hashlib.file_digest(source.open('rb'), 'sha256').hexdigest()
        size = source.stat().st_size
        parts = []
        if size <= LIMIT:
            dest = folder / source.name
            if not dest.exists():
                os.link(source, dest)
            parts.append({'name': dest.name, 'bytes': size, 'sha256': digest, 'path': str(dest)})
        else:
            with source.open('rb') as inp:
                index = 1
                while data := inp.read(LIMIT):
                    dest = folder / (source.name + '.part' + str(index).zfill(3))
                    part_hash = hashlib.sha256(data).hexdigest()
                    if not dest.exists() or dest.stat().st_size != len(data):
                        dest.write_bytes(data)
                    parts.append({'name': dest.name, 'bytes': len(data), 'sha256': part_hash, 'path': str(dest)})
                    index += 1
        records.append({'original_name': source.name, 'bytes': size, 'sha256': digest, 'parts': parts})
    result = {'kind': kind, 'part_limit_bytes': LIMIT, 'files': records,
              'part_count': sum(len(r['parts']) for r in records),
              'restore': 'Concatenate numbered parts in order, then verify original SHA256; single-part files are unchanged hard links.'}
    (ROOT / ('transport_' + kind + '_manifest.json')).write_text(json.dumps(result, indent=2))
    print(json.dumps({'kind': kind, 'files': len(records), 'parts': result['part_count'], 'bytes': sum(r['bytes'] for r in records)}))


if __name__ == '__main__':
    prepare(sys.argv[1])
