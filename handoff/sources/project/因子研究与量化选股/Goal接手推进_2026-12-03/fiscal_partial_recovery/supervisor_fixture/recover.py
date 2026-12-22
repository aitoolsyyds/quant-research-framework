import sys
print("synthetic supervisor test only")
sys.exit(7 if sys.argv[-1]=="reject" else 0)
