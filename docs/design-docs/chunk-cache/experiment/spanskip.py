import sys, os, bisect, collections
sys.path.insert(0, sys.argv[1]); import exp
T=16<<10; WHOLE=1<<20
def h2_chunks_with_tar(tgz):
    spans,usize=exp.span_digests(tgz); tp,ents,tsz=exp.tar_entries(tgz); pp,files=exp.build_payload(tp,ents)
    total=sum(f[1] for f in files)
    big=[(ps,ps+sz,'W' if sz<=WHOLE else 'C') for ps,sz,_,_ in files if sz>=T]
    cuts={0,total}
    for ps,sz,_,_ in files:
        if sz>=T: cuts.add(ps); cuts.add(ps+sz)
    cl=sorted(cuts); bigset={(ps,ps+sz) for ps,sz,_,_ in files if sz>=T}
    small=[(cl[i],cl[i+1],'C') for i in range(len(cl)-1) if (cl[i],cl[i+1]) not in bigset]
    chunks=exp.run_cdc(pp,big)+exp.run_cdc(pp,small,16<<10,64<<10,256<<10)
    pstarts=[f[0] for f in files]
    ivs=[]  # (tarStart, tarEnd, digest)
    for ps,ln,d in chunks:
        pe=ps+ln; i=bisect.bisect_right(pstarts,ps)-1
        while i<len(files) and files[i][0]<pe:
            fs,fsz,to,_=files[i]; lo=max(ps,fs); hi=min(pe,fs+fsz)
            if hi>lo: ivs.append((to+(lo-fs),to+(hi-fs),d))
            i+=1
    ivs.sort(); return spans,chunks,ivs
def pair(a,b):
    la=exp.layers(*a.split(':')); lb=exp.layers(*b.split(':')); da={d for d,_,_ in la}
    aset=set()
    for _,_,p in la:
        _,ch,_=h2_chunks_with_tar(p); aset|={d for _,_,d in ch}
    tot=collections.Counter()
    for d,s,p in lb:
        if d in da: continue
        spans,ch,ivs=h2_chunks_with_tar(p); starts=[iv[0] for iv in ivs]
        for cs,ce,us,ue,_ in spans:
            i=bisect.bisect_left(starts,us)
            # also include the interval starting before us that overlaps
            j=i-1
            while j>=0 and ivs[j][1]>us: j-=1
            ok=True; anyp=False
            for k in range(j+1,len(ivs)):
                if ivs[k][0]>=ue: break
                if ivs[k][1]<=us: continue
                anyp=True
                if ivs[k][2] not in aset: ok=False; break
            tot['n']+=1; tot['comp']+=ce-cs; tot['unc']+=ue-us
            if ok: tot['skip_n']+=1; tot['skip_comp']+=ce-cs
        hit=sum(l for _,l,d in ch if d in aset); tot['pay']+=sum(l for _,l,_ in ch); tot['payhit']+=hit
    print(f"{b:45s} chunk-reuse {100*tot['payhit']/tot['pay']:5.1f}%  spans fully reusable {tot['skip_n']:4d}/{tot['n']:4d} = {100*tot['skip_n']/tot['n']:5.1f}%  compressed bytes skippable {100*tot['skip_comp']/tot['comp']:5.1f}% of {tot['comp']/1e6:.0f} MB")
for arg in sys.argv[2:]:
    a,b=arg.split(','); pair(a,b)
