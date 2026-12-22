from portal import HTTPServer,Handler
from pathlib import Path
from tempfile import TemporaryDirectory
import time
class Test(Handler):
    count=0
    def do_GET(self):
        super().do_GET()
        if self.path in ('/history','/api/portal/selection'):
            Test.count+=1
            print('history',Test.count,flush=True)
with TemporaryDirectory(dir=Path.cwd()) as tmp, HTTPServer(('127.0.0.1',8772),Test) as server:
    server.notes_dir=Path(tmp)
    server.timeout=2
    end=time.monotonic()+180
    print('http://127.0.0.1:8772/apps/web/selection',flush=True)
    while Test.count<3 and time.monotonic()<end:
        server.handle_request()
