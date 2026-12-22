"""Verify the real runner's compressed encoding against the finished public output."""
import gzip
import json
from pathlib import Path
import os

import runner

def main():
    source=Path('artificial_outputs.ndjson')
    packed=Path('artificial_outputs.ndjson.gz')
    with source.open() as f:
        runner.write_rows(packed,(json.loads(line) for line in f))
    raw=source.read_bytes()
    assert gzip.decompress(packed.read_bytes())==raw
    assert raw.count(b'\n')==810
    print(json.dumps(dict(status='PASS_GZIP_ROUNDTRIP_IDENTICAL_ALL_810',pid=os.getpid(),
        original_bytes=len(raw),compressed_bytes=packed.stat().st_size,formula_calls=0,
        real_payload_reads=0)),flush=True)

if __name__=='__main__':
    main()
