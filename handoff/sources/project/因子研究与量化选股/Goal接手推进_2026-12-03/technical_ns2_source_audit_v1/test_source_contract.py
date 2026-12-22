from pathlib import Path
from datetime import date,datetime,timezone
import struct,json
from recover import equal_float,clocks
H=Path(__file__).resolve().parent
assert equal_float(None,None)and not equal_float(None,0.0)
assert not equal_float(-0.0,0.0)
nan=struct.unpack('>d',bytes.fromhex('7ff8000000000001'))[0];assert equal_float(nan,nan)
cal=clocks([dict(session_date='2024-05-10',close='2024-05-10T20:00:00+00:00'),dict(session_date='2024-05-13',close='2024-05-13T20:00:00+00:00'),dict(session_date='2025-12-31',close='2025-12-31T21:00:00+00:00'),dict(session_date='2026-01-02',close='2026-01-02T21:00:00+00:00')])
assert cal[date(2024,5,10)]==datetime(2024,5,13,20,tzinfo=timezone.utc)
assert cal[date(2025,12,31)]==datetime(2026,1,2,21,tzinfo=timezone.utc)
with(H/'SOURCE_CONTRACT_TEST.json').open('x')as f:json.dump(dict(status='5_ARTIFICIAL_INPUT_NULL_IEEE_AND_NEXTSESSION_CONTRACT_CHECKS_PASSED',quote_reads=0,formula_calls=0,formal_credit=0),f,indent=2)
print('5 artificial source contract checks passed')
