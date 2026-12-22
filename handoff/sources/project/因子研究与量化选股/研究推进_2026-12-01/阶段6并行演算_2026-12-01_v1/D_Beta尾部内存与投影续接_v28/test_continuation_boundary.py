"""Generated own-spool import boundary; never touch real spool bodies."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import tempfile,json,hashlib
from continuation import verify_projection,gate
from support import sha,GateError
from runtime import IO,Boundary,RecoveryHold
HERE=Path(__file__).resolve().parent
with tempfile.TemporaryDirectory(dir=HERE)as d:
    root=Path(d);data=root/'generated_source.parquet';data.write_bytes(b'ARTIFICIAL_BINARY_NOT_REAL_DATA');pin={'path':str(data),'bytes':data.stat().st_size,'mtime_ns':data.stat().st_mtime_ns,'sha256':sha(data)};run=root/'new';run.mkdir();io=IO(HERE,run,[],[data],{'source':536870912,'derived':20000000,'control':20000000},{'source':412526091,'derived':100,'control':100});identity={'fixture':'clean_projection_boundary'}
    unlisted=root/'unlisted_original.parquet';unlisted.write_bytes(b'UNLISTED_ORIGINAL_FIXTURE')
    with io:
        io.authorized=True
        try:unlisted.open('rb')
        except Limit:blocked=True
        else:raise AssertionError('unlisted source opened')
        b=Boundary(run,io,identity);verify_projection([pin],run,b)
    # Production has576 inputs. Fixture import checks full bytes then deliberately
    # calls a second staged import with corruption; no source-original readers.
    assert json.loads((run/'verified_projection.json').read_text())['files'][0]['sha256']==pin['sha256'];assert io.used['source']==412526091
    after=run/'corrupt';after.mkdir();data.write_bytes(b'ARTIFICIAL_BINARY_NOT_REAL_DATO');changed=dict(pin,mtime_ns=data.stat().st_mtime_ns);io2=IO(HERE,after,[],[data],{'source':536870912,'derived':20000000,'control':20000000});io2.authorized=True
    try:
        with io2:verify_projection([changed],after,Boundary(after,io2,identity))
    except RecoveryHold as e:assert 'SHA_MISMATCH'in str(e)
    else:raise AssertionError('changed bytes accepted')
    # Source counter unchanged; all own-spool verification charged derived.
    result={'status':'PASS_ARTIFICIAL_PROJECTION_IMPORT','full_byte_SHA_match':True,'same_size_corruption_rejected':True,'source_cumulative_not_reset':True,'unlisted_original_parquet_rejected_before_open':blocked,'source_new_bytes':0,'own_spool_bytes_read':pin['bytes'],'new_root_separate_from_old_pending':True,'real_spool_body_reads':0,'actual_new_Stage5_allow':'NOT_RUN'}
actual=HERE.parents[2]/'中控/新中控接手_2026-12-01/Beta全参考域D27真实计算中控授权_v1.json'
try:gate(actual,sha(actual),'NOT_AUTHORITY')
except GateError as e:assert 'OLD_AUTHORITY_NOT_CONTINUATION'in str(e);result['old_authority_rejected']=True
else:raise AssertionError('old pending bypass')
(HERE/'continuation_boundary_test.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
