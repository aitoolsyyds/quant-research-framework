import sys
import pyarrow as pa
pa.set_cpu_count(2);pa.set_io_thread_count(2)
from phase_impl import execute
if __name__=='__main__':
 phase,task=sys.argv[1:];execute(phase,task)
