import sys, os, json, gzip, hashlib, tarfile, subprocess, bisect, io, urllib.request, collections
HERE=os.path.dirname(os.path.abspath(__file__)); BLOBS=os.path.join(HERE,'blobs'); os.makedirs(BLOBS,exist_ok=True)
SPAN=4<<20; MIN=128<<10; TGT=512<<10; MAX=2<<20; WHOLE=1<<20; TINY=4<<10

def hub_token(repo):
    u=f'https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repo}:pull'
    return json.load(urllib.request.urlopen(u))['token']
def hub_get(repo,path,tok,accept=None):
    req=urllib.request.Request(f'https://registry-1.docker.io/v2/{repo}/{path}',headers={'Authorization':'Bearer '+tok,
        'Accept':accept or 'application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json'})
    return urllib.request.urlopen(req)
def layers(repo,tag):
    tok=hub_token(repo); m=json.load(hub_get(repo,'manifests/'+tag,tok))
    if 'manifests' in m:
        d=[x for x in m['manifests'] if x['platform']['os']=='linux' and x['platform']['architecture']=='amd64'][0]['digest']
        m=json.load(hub_get(repo,'manifests/'+d,tok))
    out=[]
    for l in m['layers']:
        p=os.path.join(BLOBS,l['digest'].replace(':','_')+'.tgz')
        if not os.path.exists(p):
            with hub_get(repo,'blobs/'+l['digest'],tok,'*/*') as r, open(p+'.part','wb') as f:
                while True:
                    b=r.read(1<<20)
                    if not b:break
                    f.write(b)
            os.rename(p+'.part',p)
        out.append((l['digest'],l['size'],p))
    return out

def span_digests(path):
    ck=subprocess.run([os.path.join(HERE,'spans'),path,str(SPAN)],capture_output=True,text=True,check=True).stdout.split('\n')
    pts=[]; end=None
    for ln in ck:
        if not ln:continue
        f=ln.split()
        if f[0]=='END': end=(int(f[2]),int(f[3])); continue
        pts.append((int(f[0]),int(f[1]),int(f[2])))
    fsz=os.path.getsize(path); data=open(path,'rb').read()
    spans=[]  # (compStart, compEnd, uStart, uEnd, digest)
    for i,(bits,cin,cout) in enumerate(pts):
        cs=cin-(1 if bits else 0)
        ce=pts[i+1][1] if i+1<len(pts) else fsz
        ue=pts[i+1][2] if i+1<len(pts) else end[1]
        spans.append((cs,ce,cout,ue,hashlib.sha256(data[cs:ce]).hexdigest()))
    return spans, end[1]

def tar_entries(tgz):
    """decompress to .tar; return (tarpath, [(offset_data,size,name)] for regular files, total uncompressed size)"""
    tp=tgz[:-4]+'.tar'
    if not os.path.exists(tp):
        with gzip.open(tgz,'rb') as g, open(tp+'.part','wb') as o:
            while True:
                b=g.read(1<<22)
                if not b:break
                o.write(b)
        os.rename(tp+'.part',tp)
    ents=[]
    with tarfile.open(tp,'r:') as t:
        for m in t:
            if m.isreg() and m.size>0: ents.append((m.offset_data,m.size,m.name))
    return tp, ents, os.path.getsize(tp)

def build_payload(tp,ents):
    """concatenate regular-file payloads (headers stripped). returns payload path, list of (pstart, plen, tarOff, name)"""
    pp=tp+'.payload'; files=[]; pos=0
    need=not os.path.exists(pp)
    with open(tp,'rb') as t, (open(pp+'.part','wb') if need else open(os.devnull,'wb')) as o:
        for off,sz,name in ents:
            if need:
                t.seek(off); left=sz
                while left>0:
                    b=t.read(min(left,1<<22)); o.write(b); left-=len(b)
            files.append((pos,sz,off,name)); pos+=sz
    if need: os.rename(pp+'.part',pp)
    return pp,files

def run_cdc(path,segs,mn=MIN,tg=TGT,mx=MAX):
    inp='\n'.join(f'{s} {e} {m}' for s,e,m in segs)+'\n'
    r=subprocess.run([os.path.join(HERE,'cdc'),path,str(mn),str(tg),str(mx)],input=inp,capture_output=True,text=True,check=True)
    out=[]
    for ln in r.stdout.split('\n'):
        if ln:
            a,b,c=ln.split(); out.append((int(a),int(b),c))
    return out

def span_to_payload_pos(u,files,pstarts,toffs):
    """map raw uncompressed tar offset u to payload-stream position (next payload byte at/after u)"""
    i=bisect.bisect_right(toffs,u)-1
    if i>=0:
        ps,sz,to,_=files[i]
        if u<to+sz: return ps+(u-to)
        return ps+sz
    return 0

def policies(tgz):
    spans,usize=span_digests(tgz)
    tp,ents,tsz=tar_entries(tgz)
    pp,files=build_payload(tp,ents)
    pstarts=[f[0] for f in files]; toffs=[f[2] for f in files]
    total_payload=sum(f[1] for f in files)
    res={'spans':spans,'usize':usize,'payload':total_payload,'nfiles':len(files)}
    # P1 semantic-cas: file-scoped; tiny (<4K) gap; <=1MiB whole; else CDC within file
    segs=[]
    for ps,sz,_,_ in files:
        if sz<TINY: continue
        segs.append((ps,ps+sz,'W' if sz<=WHOLE else 'C'))
    res['P1_filescoped_tinygap']=run_cdc(pp,segs)
    # P1b: file-scoped, no tiny gap (every file an object)
    segs=[(ps,ps+sz,'W' if sz<=WHOLE else 'C') for ps,sz,_,_ in files]
    res['P1b_filescoped_allfiles']=run_cdc(pp,segs)
    # P2 packed: CDC over stripped payload stream; forced cuts at edges of files >= MIN
    cuts={0,total_payload}
    for ps,sz,_,_ in files:
        if sz>=MIN: cuts.add(ps); cuts.add(ps+sz)
    cl=sorted(cuts); segs=[(cl[i],cl[i+1],'C') for i in range(len(cl)-1)]
    res['P2_packed']=run_cdc(pp,segs)
    # P3 packed + forced cut at span boundaries (nesting)
    for cs,ce,us,ue,d in spans: cuts.add(span_to_payload_pos(us,files,pstarts,toffs))
    cl=sorted(cuts); segs=[(cl[i],cl[i+1],'C') for i in range(len(cl)-1)]
    res['P3_packed_spannested']=run_cdc(pp,segs)
    # H: hybrid — files >= MIN file-scoped (512K profile); files < MIN packed in stream order with small profile
    big=[(ps,ps+sz,'W' if sz<=WHOLE else 'C') for ps,sz,_,_ in files if sz>=MIN]
    smallcuts={0,total_payload}
    for ps,sz,_,_ in files:
        if sz>=MIN: smallcuts.add(ps); smallcuts.add(ps+sz)
    cl=sorted(smallcuts); bigset={(ps,ps+sz) for ps,sz,_,_ in files if sz>=MIN}
    small=[(cl[i],cl[i+1],'C') for i in range(len(cl)-1) if (cl[i],cl[i+1]) not in bigset]
    for tag,(mn,tg,mx) in {'64K':(16<<10,64<<10,256<<10),'128K':(32<<10,128<<10,512<<10),'256K':(64<<10,256<<10,1<<20)}.items():
        res['H_hybrid_small'+tag]=run_cdc(pp,big)+run_cdc(pp,small,mn,tg,mx)
    # H2: per-file objects for files >= 16K, pack only files < 16K with 64K target
    T=16<<10
    big=[(ps,ps+sz,'W' if sz<=WHOLE else 'C') for ps,sz,_,_ in files if sz>=T]
    cuts={0,total_payload}
    for ps,sz,_,_ in files:
        if sz>=T: cuts.add(ps); cuts.add(ps+sz)
    cl=sorted(cuts); bigset={(ps,ps+sz) for ps,sz,_,_ in files if sz>=T}
    small=[(cl[i],cl[i+1],'C') for i in range(len(cl)-1) if (cl[i],cl[i+1]) not in bigset]
    res['H2_file>=16K_pack<16K@64K']=run_cdc(pp,big)+run_cdc(pp,small,16<<10,64<<10,256<<10)
    # P4 raw tar stream CDC, headers included, no file awareness (control)
    res['P4_rawtar']=run_cdc(tp,[(0,tsz,'C')])
    # P5 fixed 1MiB within file, Nydus-style (control)
    segs=[]
    for ps,sz,_,_ in files:
        for o in range(0,sz,1<<20): segs.append((ps+o,min(ps+o+(1<<20),ps+sz),'W'))
    res['P5_fixed1M_infile']=run_cdc(pp,segs)
    return res

def summarize(nameA,A,nameB,B):
    print(f'\n### {nameB} vs {nameA}')
    la=layers(*nameA.split(':')); lb=layers(*nameB.split(':'))
    da={d for d,_,_ in la}
    same=[(d,s) for d,s,_ in lb if d in da]; diff=[(d,s,p) for d,s,p in lb if d not in da]
    print(f'B layers: {len(lb)}; identical-digest layers (already shared by containerd): {len(same)} = {sum(s for _,s in same)/1e6:.1f} MB compressed')
    print(f'differing layers: {len(diff)} = {sum(s for _,s,_ in diff)/1e6:.1f} MB compressed')
    # union of A's identities across ALL its layers
    ra=[policies(p) for _,_,p in la]
    aspan={d for r in ra for *_,d in r['spans']}
    apol={k:{c[2] for r in ra for c in r[k]} for k in ra[0] if k[0] in 'PH'}
    tot=collections.Counter()
    for d,s,p in diff:
        r=policies(p)
        tot['usize']+=r['usize']; tot['payload']+=r['payload']; tot['nfiles']+=r['nfiles']
        # span reuse: uncompressed bytes of spans whose compressed digest exists in A
        tot['span_hit']+=sum(ue-us for cs,ce,us,ue,dg in r['spans'] if dg in aspan); tot['nspans']+=len(r['spans'])
        for k in apol:
            ch=r[k]; tot[k+'_cov']+=sum(l for _,l,_ in ch); tot[k+'_hit']+=sum(l for _,l,d in ch if d in apol[k]); tot[k+'_n']+=len(ch)
    U=tot['usize']; P=tot['payload']
    print(f'uncompressed tar bytes: {U/1e6:.1f} MB; regular-file payload: {P/1e6:.1f} MB ({tot["nfiles"]} files)')
    print(f'{"policy":28s} {"objects":>8s} {"covered%":>9s} {"reuse% of payload":>18s}')
    print(f'{"SOCI span digest (4MiB)":28s} {tot["nspans"]:8d} {100:9.1f} {100*tot["span_hit"]/U:18.2f}   (of uncompressed tar bytes)')
    for k in apol:
        print(f'{k:28s} {tot[k+"_n"]:8d} {100*tot[k+"_cov"]/P:9.1f} {100*tot[k+"_hit"]/P:18.2f}')

if __name__=='__main__':
    pairs=[a.split(',') for a in sys.argv[1:]]
    for a,b in pairs: summarize(a,None,b,None)
