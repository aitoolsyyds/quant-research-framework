"""Restore downloaded transport files and verify every part and original SHA256."""
import hashlib
import json
from pathlib import Path
import shutil
import sys

manifest_path, downloaded_dir, output_dir = map(Path, sys.argv[1:])
manifest = json.loads(manifest_path.read_text())
output_dir.mkdir(parents=True, exist_ok=True)
for file in manifest['files']:
    output = output_dir / file['original_name']
    with output.open('wb') as out:
        for part in file['parts']:
            local = downloaded_dir / part['name']
            if local.stat().st_size != part['bytes'] or hashlib.file_digest(local.open('rb'), 'sha256').hexdigest() != part['sha256']:
                raise ValueError('Part verification failed: ' + part['name'])
            with local.open('rb') as inp:
                shutil.copyfileobj(inp, out)
    if output.stat().st_size != file['bytes'] or hashlib.file_digest(output.open('rb'), 'sha256').hexdigest() != file['sha256']:
        raise ValueError('Restored file verification failed: ' + file['original_name'])
    print('VERIFIED', file['original_name'])
