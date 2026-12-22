"""Build two browser-uploadable packages; credentials and environments are excluded."""
import hashlib
import json
from pathlib import Path
import zipfile

ROOT = Path(__file__).resolve().parent
OUT = ROOT / 'deliverables'
OUT.mkdir(exist_ok=True)
shared_names = ['DATA_HANDOFF.md', 'download_manifest.json', 'dedup_manifest.json',
                'file_dedup_audit.json', 'primary_keys.json', 'coverage_samples.json',
                'field_dictionary.csv', 'collect.py', 'deduplicate.py', 'coverage_samples.py',
                'environment/requirements.txt']
shared = [ROOT / n for n in shared_names] + sorted((ROOT / 'source_docs').glob('*'))
key = (Path.home() / '.config/quant-research/sharadar.key').read_bytes().strip()
for path in shared:
    if key in path.read_bytes():
        raise ValueError('Credential found in package metadata')
packages = []
for kind in ['raw', 'clean']:
    members = sorted((ROOT / kind).glob('*.zip' if kind == 'raw' else '*.parquet'))
    if kind == 'clean':
        members += sorted((ROOT / kind).glob('*.audit.json'))
    members += shared
    output = OUT / ('Sharadar_FullHistory_20261201_' + kind + '.zip')
    inventory = []
    with zipfile.ZipFile(output, 'w', compression=zipfile.ZIP_STORED, allowZip64=True) as archive:
        for path in members:
            archive.write(path, path.relative_to(ROOT).as_posix())
            inventory.append({'path': path.relative_to(ROOT).as_posix(), 'bytes': path.stat().st_size,
                              'sha256': hashlib.file_digest(path.open('rb'), 'sha256').hexdigest()})
    with zipfile.ZipFile(output) as archive:
        bad = archive.testzip()
        if bad:
            raise ValueError('Package CRC failed: ' + bad)
    record = {'name': output.name, 'bytes': output.stat().st_size,
              'sha256': hashlib.file_digest(output.open('rb'), 'sha256').hexdigest(),
              'members': inventory, 'zip_crc_verified': True, 'credential_included': False}
    packages.append(record)
    print(json.dumps({k:v for k,v in record.items() if k!='members'}), flush=True)
(ROOT / 'package_manifest.json').write_text(json.dumps(packages, indent=2))
(OUT / 'SHA256SUMS.txt').write_text(''.join(x['sha256']+'  '+x['name']+'\n' for x in packages))
