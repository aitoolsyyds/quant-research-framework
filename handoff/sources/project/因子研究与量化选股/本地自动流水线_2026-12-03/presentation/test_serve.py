from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

from serve import handler_for


class ReadOnly(unittest.TestCase):
    def test_live_http_status_boundary(self):
        with TemporaryDirectory() as tmp:
            path=Path(tmp).resolve()/'status.json'
            with ThreadingHTTPServer(('127.0.0.1',0),handler_for(path)) as server:
                worker=Thread(target=server.serve_forever)
                worker.start()
                def send(method,target='/'):
                    conn=HTTPConnection('127.0.0.1',server.server_port,timeout=4)
                    try:
                        conn.request(method,target)
                        response=conn.getresponse()
                        return response.status,dict(response.getheaders()),response.read().decode()
                    finally:
                        conn.close()
                try:
                    self.assertEqual(send('GET')[0],503)
                    example=dict(schema_version=1,stage='calculation_correctness_only',updated_at='2026-12-03T10:00:00+11:00',
                                 counts={'calculated':4,'check_passed':2,'reused':1,'pending':3,'failed':1},
                                 families={'PRICE265':{'counts':{'calculated':4,'check_passed':2,'reused':1}}},
                                 active_tasks=[dict(id='price265-check',family='PRICE265',state='checking',attempt=1)],
                                 issues=[dict(id='test',reason='<unsafe>')],paused=True,
                                 resources={'comparison_slots':1},versions={'adapter':'fixture'})
                    path.write_text(json.dumps(example))
                    old=path.read_bytes()
                    code,headers,data=send('GET')
                    self.assertEqual(code,200)
                    for needle in ('计算完成','检查通过','复用结果','调度已暂停','price265-check','comparison_slots','fixture'):
                        self.assertIn(needle,data)
                    self.assertIn('&lt;unsafe&gt;',data)
                    self.assertNotIn('<unsafe>',data)
                    self.assertEqual(headers['Cache-Control'],'no-store')
                    self.assertNotIn('http:',data)
                    self.assertEqual(send('HEAD')[2],'')
                    self.assertEqual(send('POST')[0],405)
                    self.assertEqual(send('GET','/status.json')[0],404)
                    self.assertEqual(path.read_bytes(),old)
                    path.write_text(json.dumps(example|{'stage':'efficacy'}))
                    self.assertEqual(send('GET')[0],503)
                    path.write_text('{')
                    self.assertEqual(send('GET')[0],503)
                finally:
                    server.shutdown()
                    worker.join(5)


if __name__=='__main__':
    unittest.main()
