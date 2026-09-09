"""Registry bytes needed on a warm node with block-granular partial fetch and
headers carried in the chunk index (i.e. after the structural fix).

For each differing layer of the newer image: non-resident payload chunks are
the only bytes that must come from the registry; each is fetched as the
deflate blocks covering it (32 KiB windows come from resident chunks or the
index). Reports compressed bytes fetched vs today (whole layer), number of
range requests with/without coalescing, and the share of files whose first
open needs no network at all."""
import sys, os, bisect, collections, subprocess, statistics
sys.path.insert(0, sys.argv[1]); import exp
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from spanskip import h2_chunks_with_tar
HERE=sys.argv[1]
def block_table(tgz):
    out=subprocess.run([os.path.join(HERE,'blocks'),tgz],capture_output=True,text=True,check=True).stdout.split('\n')
    pts=[]; end=None
    for ln in out:
        if not ln: continue
        f=ln.split()
        if f[0]=='END': end=(int(f[2]),int(f[3])); continue
        pts.append((int(f[0]),int(f[1]),int(f[2])))
    # block i: uncompressed [out_i, out_{i+1}), compressed [in_i-(bits?1:0), in_{i+1})
    blocks=[]
    for i,(bits,cin,cout) in enumerate(pts):
        nin=pts[i+1][1] if i+1<len(pts) else end[0]
        nout=pts[i+1][2] if i+1<len(pts) else end[1]
        blocks.append((cout,nout,cin-(1 if bits else 0),nin))
    return blocks
def pair(a,b,coalesce=128<<10):
    la=exp.layers(*a.split(':')); lb=exp.layers(*b.split(':')); da={d for d,_,_ in la}
    aset=set()
    for _,_,p in la:
        _,ch,_=h2_chunks_with_tar(p); aset|={d for _,_,d in ch}
    tot=collections.Counter(); bsizes=[]
    for d,s,p in lb:
        if d in da: continue
        spans,ch,ivs=h2_chunks_with_tar(p); blocks=block_table(p)
        bsizes+= [b[3]-b[2] for b in blocks]
        bouts=[b[0] for b in blocks]
        tot['comp']+=os.path.getsize(p)
        need=set()
        for lo,hi,dg in ivs:
            if dg in aset: continue
            i=bisect.bisect_right(bouts,lo)-1
            while i<len(blocks) and blocks[i][0]<hi:
                need.add(i); i+=1
        # runs of needed blocks -> range requests
        ns=sorted(need); runs=[]
        for i in ns:
            if runs and i==runs[-1][1]+1: runs[-1][1]=i
            else: runs.append([i,i])
        fetched=sum(blocks[j][3]-blocks[i][2] for i,j in runs)
        # coalesce runs whose compressed gap < coalesce
        cr=[]
        for i,j in runs:
            if cr and blocks[i][2]-blocks[cr[-1][1]][3] < coalesce: cr[-1][1]=j
            else: cr.append([i,j])
        fetched_c=sum(blocks[j][3]-blocks[i][2] for i,j in cr)
        tot['fetched']+=fetched; tot['fetched_c']+=fetched_c; tot['reqs']+=len(runs); tot['reqs_c']+=len(cr); tot['spans']+=len(spans)
        # files whose first open needs no network: all payload intervals resident
        tp,ents,_=exp.tar_entries(p)
        starts=[iv[0] for iv in ivs]
        for off,sz,name in ents:
            i=bisect.bisect_right(starts,off)-1
            ok=True
            while i<len(ivs) and ivs[i][0]<off+sz:
                if ivs[i][1]>off and ivs[i][2] not in aset: ok=False; break
                i+=1
            tot['files']+=1; tot['fbytes']+=sz
            if ok: tot['files_ok']+=1; tot['fbytes_ok']+=sz
    print(f"{b:38s} registry bytes on warm start: {100*tot['fetched']/tot['comp']:5.1f}% of today ({tot['reqs']:5d} range reqs; today {tot['spans']:4d})  | coalesced <{coalesce>>10}K gaps: {100*tot['fetched_c']/tot['comp']:5.1f}% ({tot['reqs_c']:4d} reqs) | files openable with zero network: {100*tot['files_ok']/tot['files']:5.1f}% of files, {100*tot['fbytes_ok']/tot['fbytes']:5.1f}% of bytes | median deflate block {statistics.median(bsizes)/1024:.1f} KiB compressed")
for arg in sys.argv[2:]:
    a,b=arg.split(','); pair(a,b)
