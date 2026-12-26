#include "platform/store.hpp"
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>

namespace qmt::platform {
static void checked(const arrow::Status& s){
    if(!s.ok())throw std::runtime_error(s.ToString());
}
template<class T>T take(arrow::Result<T> value){
    checked(value.status());return std::move(value).ValueOrDie();
}
static std::shared_ptr<arrow::Schema> schema(){
    return arrow::schema({arrow::field("part",arrow::utf8(),false),
        arrow::field("idx",arrow::uint64(),false),arrow::field("body",arrow::utf8(),false)});
}
ColumnSink column_sink(const std::filesystem::path& path){
    auto output=take(arrow::io::FileOutputStream::Open(path.string()));
    std::shared_ptr<parquet::arrow::FileWriter> writer=take(parquet::arrow::FileWriter::Open(
        *schema(),arrow::default_memory_pool(),output));
    return [writer,output](std::span<const Row> rows){
    if(rows.empty()){checked(writer->Close());checked(output->Close());return;}
    arrow::StringBuilder part,body;
    arrow::UInt64Builder idx;
    for(const auto& r:rows){
        checked(part.Append(r.part));checked(idx.Append(r.idx));checked(body.Append(r.body));
    }
    auto table=arrow::Table::Make(schema(),{take(part.Finish()),take(idx.Finish()),take(body.Finish())});
    checked(writer->WriteTable(*table,1024));
    };
}
bool matching_columnar(const std::filesystem::path& path,const Rows& expected){
    auto in=take(arrow::io::ReadableFile::Open(path.string()));
    auto reader=take(parquet::arrow::OpenFile(in,arrow::default_memory_pool()));
    if(reader->num_row_groups()<=0||reader->num_row_groups()>1024)return false;
    std::vector<bool> seen(expected.size());
    size_t count=0;
    for(int group=0;group<reader->num_row_groups();++group){
    std::shared_ptr<arrow::Table> table;
    checked(reader->ReadRowGroup(group,&table));
    table=take(table->CombineChunks());
    checked(table->ValidateFull());
    if(!table->schema()->Equals(*schema())||!table->num_rows()||table->num_rows()>100000)
        throw std::runtime_error("invalid Parquet schema or size");
    for(const auto& col:table->columns())if(col->num_chunks()!=1||col->null_count())throw std::runtime_error("invalid Parquet column");
    auto a=std::static_pointer_cast<arrow::StringArray>(table->column(0)->chunk(0));
    auto b=std::static_pointer_cast<arrow::UInt64Array>(table->column(1)->chunk(0));
    auto c=std::static_pointer_cast<arrow::StringArray>(table->column(2)->chunk(0));
    for(int64_t i=0;i<table->num_rows();++i){
        const auto key=std::make_pair(a->GetString(i),b->Value(i));
        const auto pos=std::lower_bound(expected.begin(),expected.end(),key,[](const Row& r,const auto& k){
            return std::tie(r.part,r.idx)<std::tie(k.first,k.second);
        });
        if(pos==expected.end()||pos->part!=key.first||pos->idx!=key.second||
           pos->body!=c->GetView(i)||seen[pos-expected.begin()])return false;
        seen[pos-expected.begin()]=true;
        ++count;
    }
    }
    return count==expected.size();
}
}
