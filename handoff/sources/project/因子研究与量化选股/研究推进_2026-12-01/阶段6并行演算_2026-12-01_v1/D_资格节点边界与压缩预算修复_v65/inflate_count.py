"""Count one bound gzip member, with checksum validation and no JSON decode."""
import hashlib
import json
import os
from pathlib import Path
import resource
import sys
import zlib

HERE = Path(__file__).resolve().parent
D63 = HERE.parent / 'D_四锚点参考节点与资格供给_v63'
D64 = HERE.parent / 'D_四锚点完整参考资格名册_v64'
READSET_SHA = 'ccd3ac08b006dd5e2b20e663eb2fd0239a1772212971213f0e851754025873dc'
FAILURE_MANIFEST_SHA = '8f056da7eb6c9e79599dca7adc21b9b1e1a52861471b068b0e94adcb03eaa895'
LIMIT = 128 << 20


def sha(data):
    return hashlib.sha256(data).hexdigest()


def count_single_member(raw, cap):
    codec = zlib.decompressobj(31)
    size = 0
    for start in range(0, len(raw), 65536):
        compressed = raw[start:start+65536]
        while compressed:
            if codec.eof:
                raise ValueError('trailing data or second gzip member')
            piece = codec.decompress(compressed, min(1 << 20, cap + 1 - size))
            size += len(piece)
            if size > cap:
                return size, False
            if codec.unused_data:
                raise ValueError('trailing data or second gzip member')
            compressed = codec.unconsumed_tail
    if not codec.eof:
        raise ValueError('incomplete gzip member or trailer')
    return size, True


def main():
    out = HERE / 'inflate_receipt.json'
    if out.exists():
        raise ValueError('count attempt exists')
    record = {'pid':os.getpid(), 'status':'FAILED_RETAINED', 'bound_bytes_read':0,
              'limit_bytes':LIMIT, 'qualification_rows_decoded':0, 'real_roster_runs':0}
    try:
        meta = (D63/'scope/prepared_readset.json').read_bytes()
        failure_meta = (D64/'delivery_manifest.json').read_bytes()
        if sha(meta)!=READSET_SHA or sha(failure_meta)!=FAILURE_MANIFEST_SHA:
            raise ValueError('frozen plan or failure manifest changed')
        failure = D64/'failure_receipt.json'
        old = failure.read_bytes()
        old_pin = json.loads(failure_meta)['members'][str(failure)]
        if len(old)!=old_pin['bytes'] or sha(old)!=old_pin['sha256']:
            raise ValueError('frozen D64 failure changed')
        old = json.loads(old)
        pin = json.loads(meta)['files_once']['compressed_prepared_intervals']
        path = Path(pin['path'])
        before = path.stat()
        if (before.st_size,before.st_mtime_ns)!=(pin['bytes'],pin['mtime_ns']):
            raise ValueError('bound compressed file stat changed')
        record['source_pin'] = pin
        with path.open('rb') as stream:
            raw = stream.read(pin['bytes']+1)
        record['bound_bytes_read'] = len(raw)
        after = path.stat()
        if (len(raw),sha(raw),after.st_size,after.st_mtime_ns)!=(
            pin['bytes'],pin['sha256'],before.st_size,before.st_mtime_ns):
            raise ValueError('bound compressed content changed')
        size, complete = count_single_member(raw,LIMIT)
        record.update(status='EXACT_SINGLE_MEMBER_CRC_VERIFIED' if complete else 'INFLATE_CAP_EXCEEDED_RETAINED',
            inflated_exact_bytes=size if complete else None,
            inflated_lower_bound_bytes=size,
            gzip_members_verified=1 if complete else 0,
            crc_and_isize_verified_by_zlib=complete,
            previous_D64_total_prepared_bytes=old['actual_bytes']['prepared_once'],
            cumulative_prepared_source_bytes=old['actual_bytes']['prepared_once']+len(raw),
            inflation_count_chunk_upper_bytes=1<<20)
        if not complete:
            raise ValueError('128 MiB inflate count cap')
        record['exit']=0
    except BaseException as error:
        record.update(error=repr(error),exit=1)
        raise
    finally:
        record['rss_peak_bytes']=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
        with out.open('x') as target:
            json.dump(record,target,ensure_ascii=False,indent=2)
            target.write('\n')
        print(json.dumps(record,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
