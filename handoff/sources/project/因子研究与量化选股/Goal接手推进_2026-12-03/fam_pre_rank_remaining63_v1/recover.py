import sys
kind,task=sys.argv[1:];assert kind=='compute' and task.startswith('fam.pre_rank.bucket')
from run_gate import main
main(int(task.rsplit('bucket',1)[1]))
