/* Normalized FastCDC (Gear) over a payload file, driven by a segment list.
   stdin lines: "<start> <end> <mode>"  mode C = CDC inside segment, W = whole segment as one object.
   Segments are non-overlapping, ascending. Bytes outside segments are gaps (not indexed).
   Output lines: "<start> <len> <sha256hex>".  Params: min target max in bytes. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#ifdef __APPLE__
#include <CommonCrypto/CommonDigest.h>
#define SHA256_FN(p,n,d) CC_SHA256((p),(CC_LONG)(n),(d))
#else
#include <openssl/sha.h>
#define SHA256_FN(p,n,d) SHA256((p),(n),(d))
#endif
static uint64_t gear[256];
static void init_gear(void){ uint64_t x=0x9E3779B97F4A7C15ULL; for(int i=0;i<256;i++){ x^=x<<13; x^=x>>7; x^=x<<17; gear[i]=x; } }
static int ilog2(uint64_t v){int n=0;while(v>1){v>>=1;n++;}return n;}
static void emit(uint64_t start,const unsigned char*p,uint64_t len){
  unsigned char d[32]; SHA256_FN(p,len,d);
  printf("%llu %llu ",(unsigned long long)start,(unsigned long long)len);
  for(int i=0;i<32;i++)printf("%02x",d[i]); printf("\n");
}
int main(int argc,char**argv){
  if(argc<5){fprintf(stderr,"usage: cdc payloadfile min target max < segments\n");return 2;}
  uint64_t mn=strtoull(argv[2],0,10), tg=strtoull(argv[3],0,10), mx=strtoull(argv[4],0,10);
  int bits=ilog2(tg); uint64_t maskS=((1ULL<<(bits+2))-1)<<(64-(bits+2)); uint64_t maskL=((1ULL<<(bits-2))-1)<<(64-(bits-2));
  init_gear();
  FILE*f=fopen(argv[1],"rb"); if(!f){perror("open");return 1;}
  fseek(f,0,SEEK_END); uint64_t fsz=ftell(f); fseek(f,0,SEEK_SET);
  unsigned char*buf=malloc(fsz?fsz:1); if(fread(buf,1,fsz,f)!=fsz){fprintf(stderr,"short read\n");return 1;} fclose(f);
  char line[256]; unsigned long long s,e; char mode;
  while(fgets(line,sizeof line,stdin)){
    if(sscanf(line,"%llu %llu %c",&s,&e,&mode)!=3)continue;
    if(e>fsz)e=fsz; if(s>=e)continue;
    if(mode=='W'){ emit(s,buf+s,e-s); continue; }
    uint64_t cur=s;
    while(cur<e){
      uint64_t n=e-cur;
      if(n<=mn){ emit(cur,buf+cur,n); break; }
      if(n>mx)n=mx;
      uint64_t fp=0,i=mn, normal=tg; if(normal>n)normal=n;
      uint64_t cut=n;
      for(;i<normal;i++){ fp=(fp<<1)+gear[buf[cur+i]]; if(!(fp&maskS)){cut=i+1;goto done;} }
      for(;i<n;i++){ fp=(fp<<1)+gear[buf[cur+i]]; if(!(fp&maskL)){cut=i+1;goto done;} }
      done:
      emit(cur,buf+cur,cut); cur+=cut;
    }
  }
  return 0;
}
