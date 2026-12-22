import sys
import driver
assert len(sys.argv)==3
driver.ns['dispatch'](sys.argv[1],sys.argv[2])
