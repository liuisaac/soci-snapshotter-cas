import sys, os, bisect, collections
sys.path.insert(0, sys.argv[1]); import exp
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from spanskip import h2_chunks_with_tar
def meta_chunks_with_tar(tgz):
    tp,ents,tsz=exp.tar_entries(tgz)
    mp=tp+'.meta'; gaps=[]; pos=0
    if not os.path.exists(mp):
        with open(tp,'rb') as t, open(mp+'.part','wb') as o:
            for off,sz,_ in ents:
                if off>pos:
                    t.seek(pos); o.write(t.read(off-pos)); gaps.append((pos,off))
                pos=off+sz
            if tsz>pos: t.seek(pos); o.write(t.read(tsz-pos)); gaps.append((pos,tsz))
        os.rename(mp+'.part',mp)
    else:
        for off,sz,_ in ents:
            if off>pos: gaps.append((pos,off))
            pos=off+sz
        if tsz>pos: gaps.append((pos,tsz))
    msize=sum(e-s for s,e in gaps)
    # segments: cut whenever the tar extent would exceed 4 MiB
    segs=[]; segstart=0; extstart=gaps[0][0] if gaps else 0; mpos=0
    for s,e in gaps:
        if e-extstart>(4<<20) and mpos>segstart:
            segs.append((segstart,mpos,'C')); segstart=mpos; extstart=s
        mpos+=e-s
    if mpos>segstart: segs.append((segstart,mpos,'C'))
    chunks=exp.run_cdc(mp,segs,16<<10,64<<10,256<<10)
    # map meta positions back to tar intervals
    gstarts=[]; acc=0
    for s,e in gaps: gstarts.append(acc); acc+=e-s
    ivs=[]
    for ps,ln,d in chunks:
        pe=ps+ln; i=bisect.bisect_right(gstarts,ps)-1
        while i<len(gaps) and gstarts[i]<pe:
            gs=gstarts[i]; s,e=gaps[i]; lo=max(ps,gs); hi=min(pe,gs+(e-s))
            if hi>lo: ivs.append((s+(lo-gs),s+(hi-gs),d))
            i+=1
    ivs.sort(); return chunks,ivs,msize
def pair(a,b):
    la=exp.layers(*a.split(':')); lb=exp.layers(*b.split(':')); da={d for d,_,_ in la}
    aset=set()
    for _,_,p in la:
        _,ch,_=h2_chunks_with_tar(p); aset|={d for _,_,d in ch}
        ch,_,_=meta_chunks_with_tar(p); aset|={d for _,_,d in ch}
    tot=collections.Counter()
    for d,s,p in lb:
        if d in da: continue
        spans,ch,ivs=h2_chunks_with_tar(p); mch,mivs,msize=meta_chunks_with_tar(p)
        tot['meta']+=msize; tot['metahit']+=sum(l for _,l,d in mch if d in aset)
        allivs=sorted(ivs+mivs); starts=[iv[0] for iv in allivs]
        for cs,ce,us,ue,_ in spans:
            j=bisect.bisect_left(starts,us)-1
            while j>=0 and allivs[j][1]>us: j-=1
            ok=True
            for k in range(j+1,len(allivs)):
                if allivs[k][0]>=ue: break
                if allivs[k][1]<=us: continue
                if allivs[k][2] not in aset: ok=False; break
            tot['n']+=1; tot['comp']+=ce-cs
            if ok: tot['skip_n']+=1; tot['skip_comp']+=ce-cs
    print(f"{b:45s} meta bytes {tot['meta']/1e6:5.1f} MB reuse {100*tot['metahit']/tot['meta']:5.1f}%   spans fully reusable incl. meta {tot['skip_n']:4d}/{tot['n']:4d} = {100*tot['skip_n']/tot['n']:5.1f}%  compressed skippable {100*tot['skip_comp']/tot['comp']:5.1f}%")
for arg in sys.argv[2:]:
    a,b=arg.split(','); pair(a,b)
