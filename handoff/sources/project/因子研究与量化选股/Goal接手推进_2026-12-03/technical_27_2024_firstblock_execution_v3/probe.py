import sys,json
print(json.dumps({'sys_executable':sys.executable,'orig_argv':sys.orig_argv}))
