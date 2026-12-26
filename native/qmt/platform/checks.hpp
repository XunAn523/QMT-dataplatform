#pragma once
#include "platform/controller.hpp"
namespace qmt::platform {
// Destructive mutations are restricted to new private copies. The original
// journal and database rows remain untouched and must verify after all cases.
inline J check_recovery(const Store& original){
    const auto expected=reopen(original);
    const auto dir=original.root.parent_path()/("checks-"+unique_id());
    require(fs::create_directory(dir),"fresh test directory required");
    J results=J::object();
    for(std::string kind:{"parquet","source","results","digest","prefix"}){
        auto test=original;
        test.root=dir/kind;
        fs::copy(original.root,test.root,fs::copy_options::recursive|fs::copy_options::skip_symlinks);
        if(kind=="parquet"||kind=="source"||kind=="results"){
            auto path=kind=="parquet"?test.root/"events.parquet":
                test.root/kind/"segment-00000000000000000000.qjl";
            require(fs::file_size(path)>8192,"missing test bytes");
            fs::resize_file(path,kind=="parquet"?fs::file_size(path)-4:1024);
        }else{
            auto r=expected.report;
            if(kind=="digest")r["storage"]["digest"]=std::string(64,'0');
            else r["prefix"]["queryable_prefix"]=0;
            std::ofstream f(test.root/"report.json");
            f<<r.dump();f.close();require(bool(f),"cannot create fault");
        }
        try{reopen(test);}
        catch(const std::exception& e){results[kind]=std::string(e.what()).substr(0,180);continue;}
        throw std::runtime_error("fault accepted: "+kind);
    }
    require(rows_for(reopen(original))==rows_for(expected),"original changed");
    return {{"cases",results},{"verified_original",true},{"directory",dir.filename().string()}};
}
}
