from pathlib import Path
import importlib.util,sys
Q=Path(__file__).resolve().parent;P=Q.parent

def load(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
N=load('A47_adopted_native',P/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py')
# All imports reviewed: support/spool/gate/projection/native policy define classes only.
BC=load('A47_D28_block_consumer',P/'D_Beta尾部内存与投影续接_v28/block_consumer.py')
