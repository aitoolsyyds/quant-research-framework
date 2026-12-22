from pathlib import Path
import sys
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H.parents[1]));import api
r,a=api.binding(H.name);assert sys.argv[1:]==['check',a.TASK+'.failed_fullcheck_readback_v1'];print(__import__('json').dumps(api.check(H.name)))
