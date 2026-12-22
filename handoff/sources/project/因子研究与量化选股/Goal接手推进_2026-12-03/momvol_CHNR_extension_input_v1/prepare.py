"""Original extension materializer, only singleton native selection/output path changed."""
from pathlib import Path
import sys,hashlib,json
H=Path(__file__).resolve().parent;G=H.parent;source=G/'other4_monthly_remaining61_input_v1/recover.py';text=source.read_text();original=text
old="HERE=PACKAGE/'runs'/task";assert text.count(old)==1;text=text.replace(old,"HERE=ISOLATED_H/'runs'/task")
old="ids=sorted(int(n) for n,s in zip(q['native'],(q['state']==1).any(axis=0),strict=True) if s and int(n)%64==bucket)";assert text.count(old)==1;text=text.replace(old,'ids=[119247]')
assert sys.argv[1:]==['prepare','bucket15'];assert not(H/'runs').exists();exec(compile(text,str(source)+':only_singleton119247_and_isolated_output','exec'),dict(__file__=str(source),__name__='__main__',ISOLATED_H=H))
