import socket,threading,http.client,portal as p
with p.HTTPServer(('127.0.0.1',0),p.Handler) as server:
    t=threading.Thread(target=server.serve_forever,daemon=True)
    t.start()
    try:
        with socket.create_connection(server.server_address,timeout=2) as idle:
            c=http.client.HTTPConnection(*server.server_address,timeout=2)
            c.request('GET','/')
            res=c.getresponse()
            assert res.status==200 and res.read()==p.Path('index.html').read_bytes()
            c.close()
            print('idle preconnect did not block second connection')
    finally:
        server.shutdown()
        t.join()
