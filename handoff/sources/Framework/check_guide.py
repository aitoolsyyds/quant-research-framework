from pathlib import Path
import re,hashlib
from portal import main_route
read=lambda name:Path(name).read_text()
doc=read('首次使用.md')
page=read('index.html')+read('selection_entry.js')
labels=re.findall('「(.*?)」',doc)
assert len(labels)>=14 and all(item in page for item in labels)
for target in re.findall(r'\]\((.*?)\)',doc):
    if target.startswith('http'):assert target=='http://127.0.0.1:8769'+main_route.ROUTE
    else:assert Path(target).is_file()
assert '8769' in read('portal.py') and 'portal.py' in read('Start-Research.cmd')
print('E03 draft labels',len(labels),main_route.ROUTE,hashlib.sha256(doc.encode()).hexdigest())
