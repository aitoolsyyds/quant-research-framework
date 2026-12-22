from pathlib import Path
from decimal import Decimal
import pyarrow as pa
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;target=P/'decimal76_fixture.parquet'
values=['1.123456789012345678','1234567890123456789012345678901234567890123456789012345678.123456789012345678']
t=pa.table({'source_exact':pa.array(values,pa.string()),'normalized76':pa.array([Decimal(x)for x in values],pa.decimal256(76,18))});pq.write_table(t,target);print(target)
