"""Bit-level digest fixture for the independent A68 format reader."""
from hashlib import sha256
from struct import pack
import pyarrow as pa
from verify_frame import frame_digest
x=pa.table({'x':pa.array([0.,-0.,None],pa.float64()),'y':pa.array(['中',None,'a'],pa.string())})
expected=(b'["x", "double", 3]\n'+bytes([4])+pack('=ddd',0.,-0.,0.)+b'\n'
          +b'["y", "string", 3]\n'+bytes([2])+'["中",null,"a"]\n'.encode())
assert frame_digest(x)==sha256(expected).hexdigest()
assert frame_digest(x.take(pa.array([1,0,2])))!=frame_digest(x)
assert frame_digest(x.set_column(0,'x',pa.array([0.,-0.,0.])))!=frame_digest(x)
print('C89 public checks 3 PASS')
