import sys
sys.dont_write_bytecode=True
from pathlib import Path
import tempfile,json
import pyarrow as pa,pyarrow.parquet as pq
from sparse_spool import SpoolReader
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from projection import Counted,Meter
from unittest.mock import patch
here=Path(__file__).resolve().parent
with tempfile.TemporaryDirectory(dir=here)as d:
    p=Path(d)/'synthetic.parquet';pq.write_table(pa.table({'x':range(10000)}),p,row_group_size=100)
    reader=SpoolReader([p]);md=reader.metadata(p);before=reader.metadata_bytes
    meter=Meter(1000000,{'own':1000000})
    original=Path.open
    def tracked(path,*args,**kw):
        if path.resolve()==p.resolve():return Counted(p,meter,'own')
        return original(path,*args,**kw)
    with patch.object(Path,'open',tracked):
        rows=[v for g in [50,51]for b in reader.batches(p,g,['x'])for v in b.column(0).to_pylist()]
    assert rows==list(range(5000,5200))
    rgdata=sum(md.row_group(g).column(0).total_compressed_size for g in [50,51])
    assert meter.total==rgdata and reader.metadata_bytes==before
    (here/'sparse_test_result.json').write_text(json.dumps({'status':'PASS','fixture_RG_count':100,'read_RGs':[50,51],'metadata_read_once_bytes':before,'second_stage_column_bytes':meter.total,'expected_compressed_column_bytes':rgdata,'footer_reread_bytes':0,'real_data_reads':0},indent=2)+'\n')
    print('PASS sparse metadata-provided rowgroup read',meter.total)
