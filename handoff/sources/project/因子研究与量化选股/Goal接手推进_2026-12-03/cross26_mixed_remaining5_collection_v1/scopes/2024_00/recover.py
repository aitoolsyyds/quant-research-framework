from pathlib import Path
import importlib.util,sys
H=Path(__file__).resolve().parent;M=H.parents[1]
s=importlib.util.spec_from_file_location('_remaining5_mixed_binding',M/'binding.py');b=importlib.util.module_from_spec(s);sys.modules[s.name]=b;s.loader.exec_module(b)
if __name__=='__main__':b.bind(H)['recover_main']()
