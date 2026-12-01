#pragma once
#include <istream>
#include <ostream>
#include <stdexcept>
#include <string>
#include <cstdint>
namespace qmt {
// Local stream protocol, never native structs/pointers: QMT1 + LE u32 length + UTF-8 JSON.
// Input is capped before allocation; EOF inside a frame is a hard error.
inline bool read_frame(std::istream& in,std::string& out){
 char h[8];in.read(h,8);
 if(in.gcount()==0 && in.eof())return false;
 if(in.gcount()!=8 || std::string(h,4)!="QMT1")throw std::runtime_error("invalid bridge header");
 std::uint32_t size=0;for(int i=0;i<4;++i)size|=std::uint32_t(static_cast<unsigned char>(h[4+i]))<<(8*i);
 if(size==0||size>4096)throw std::runtime_error("bridge frame too large or empty");
 out.resize(size);in.read(out.data(),size);if(in.gcount()!=size)throw std::runtime_error("truncated bridge payload");return true;
}
inline void write_frame(std::ostream& out,const std::string& body){
 char h[8]={'Q','M','T','1',0,0,0,0};
 auto n=static_cast<std::uint32_t>(body.size());for(int i=0;i<4;++i)h[4+i]=static_cast<char>((n>>(8*i))&255);
 out.write(h,8);out.write(body.data(),body.size());
 if(!out)throw std::runtime_error("bridge output failure");
}
}
