/* Reproduces soci-snapshotter ztoc/compression/gzip_zinfo.c generate_zinfo_from_fp
   checkpoint placement. Prints one line per checkpoint: <bits> <in> <out> */
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <zlib.h>
#define WINSIZE 32768U
#define CHUNK 16384
int main(int argc,char**argv){
  if(argc<3){fprintf(stderr,"usage: spans file span\n");return 2;}
  FILE*in=fopen(argv[1],"rb"); long long span=atoll(argv[2]);
  z_stream strm; memset(&strm,0,sizeof strm);
  if(inflateInit2(&strm,47)!=Z_OK)return 1;
  unsigned char input[CHUNK], window[WINSIZE];
  long long totin=0,totout=0,last=0; int ret;
  strm.avail_out=0;
  do{
    strm.avail_in=fread(input,1,CHUNK,in);
    if(strm.avail_in==0){fprintf(stderr,"data error\n");return 1;}
    strm.next_in=input;
    do{
      if(strm.avail_out==0){strm.avail_out=WINSIZE;strm.next_out=window;}
      totin+=strm.avail_in; totout+=strm.avail_out;
      ret=inflate(&strm,Z_BLOCK);
      totin-=strm.avail_in; totout-=strm.avail_out;
      if(ret==Z_NEED_DICT||ret==Z_MEM_ERROR||ret==Z_DATA_ERROR){fprintf(stderr,"inflate err %d\n",ret);return 1;}
      if(ret==Z_STREAM_END){
        if(strm.avail_in>0||ungetc(getc(in),in)!=EOF){
          if(inflateReset2(&strm,47)!=Z_OK)return 1;
          if(strm.avail_in>0)continue;
        }
        break;
      }
      if((strm.data_type&128)&&!(strm.data_type&64)&&(totout==0||totout-last>span)){
        printf("%d %lld %lld\n",(int)(strm.data_type&7),totin,totout);
        last=totout;
      }
    }while(strm.avail_in!=0);
  }while(ret!=Z_STREAM_END);
  printf("END 0 %lld %lld\n",totin,totout);
  return 0;
}
