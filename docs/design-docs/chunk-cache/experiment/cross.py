# Cross-family sharing: for each image, how much of its payload (by H2 policy chunks) exists in the union of OTHER images' chunks.
import sys, collections
from exp import layers, policies
imgs=sys.argv[1:]
chunks={}; pay={}
for im in imgs:
    ls=layers(*im.split(':'))
    cs=collections.Counter(); p=0
    for _,_,path in ls:
        r=policies(path); p+=r['payload']
        for _,l,d in r['H2_file>=16K_pack<16K@64K']: cs[d]=l
    chunks[im]=cs; pay[im]=p
print(f'{"image":45s} {"payload MB":>10s} {"shared w/ any other image %":>28s}')
for im in imgs:
    others=set().union(*[set(chunks[o]) for o in imgs if o!=im])
    hit=sum(l for d,l in chunks[im].items() if d in others)
    print(f'{im:45s} {pay[im]/1e6:10.1f} {100*hit/pay[im]:28.2f}')
