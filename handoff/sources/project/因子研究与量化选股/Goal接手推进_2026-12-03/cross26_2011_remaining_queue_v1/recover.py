import sys
from controller import dispatcher
if __name__=='__main__':
 assert len(sys.argv)==3
 dispatcher(*sys.argv[1:])
