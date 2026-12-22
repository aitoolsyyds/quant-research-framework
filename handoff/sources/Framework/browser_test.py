"""Finite interactive smoke test: two full requests, then close for connection error testing."""
from portal import Handler, HTTPServer
import time
class Test(Handler):
    completed=0
    def do_GET(self):
        super().do_GET()
        if self.path=='/history':
            Test.completed+=1
            print('history',Test.completed,flush=True)
with HTTPServer(('127.0.0.1',8769),Test) as server:
    server.timeout=2
    deadline=time.monotonic()+120
    print('http://127.0.0.1:8769/',flush=True)
    while Test.completed<2 and time.monotonic()<deadline:
        server.handle_request()
