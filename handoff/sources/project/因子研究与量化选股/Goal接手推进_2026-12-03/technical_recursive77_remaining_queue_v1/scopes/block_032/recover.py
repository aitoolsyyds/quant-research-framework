from pathlib import Path
import sys,importlib.util
H=Path(__file__).resolve().parent;MASTER=H.parents[1];sys.path.insert(0,str(MASTER));s=importlib.util.spec_from_file_location('_recursive_scope_entry',MASTER/'recover.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H
if __name__=='__main__':m.main()
