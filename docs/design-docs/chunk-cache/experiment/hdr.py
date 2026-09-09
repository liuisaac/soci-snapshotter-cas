import sys, tarfile, collections
sys.path.insert(0, sys.argv[1]); import exp
def hdrs(p):
    tp,_,_=exp.tar_entries(p); out={}
    with tarfile.open(tp,'r:') as t:
        for m in t:
            with open(tp,'rb') as f:
                f.seek(m.offset); raw=f.read(m.offset_data-m.offset)
            out[m.name]=(raw, m.mtime, m.size, m.isreg())
    return out
for arg in sys.argv[2:]:
    a,b=arg.split(',')
    A={}; 
    for _,_,p in exp.layers(*a.split(':')): A.update(hdrs(p))
    da={d for d,_,_ in exp.layers(*a.split(':'))}
    c=collections.Counter()
    for d,_,p in exp.layers(*b.split(':')):
        if d in da: continue
        for name,(raw,mt,sz,reg) in hdrs(p).items():
            c['n']+=1
            if name in A:
                c['samepath']+=1
                if A[name][0]==raw: c['samehdr']+=1
                elif A[name][1]!=mt: c['mtime_diff']+=1
                else: c['other_diff']+=1
    print(f"{b:45s} entries {c['n']:5d}  same path {c['samepath']:5d}  identical header {c['samehdr']:5d} ({100*c['samehdr']/c['n']:.0f}%)  mtime differs {c['mtime_diff']:5d}  other diff {c['other_diff']}")
