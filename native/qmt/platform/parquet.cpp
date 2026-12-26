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
    return [writer,output](const Rows& rows){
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
Rows read_columnar(const std::filesystem::path& path){
    auto in=take(arrow::io::ReadableFile::Open(path.string()));
    auto reader=take(parquet::arrow::OpenFile(in,arrow::default_memory_pool()));
    std::shared_ptr<arrow::Table> table;
    checked(reader->ReadTable(&table));
    table=take(table->CombineChunks());
    checked(table->ValidateFull());
    if(!table->schema()->Equals(*schema())||!table->num_rows()||table->num_rows()>100000)
        throw std::runtime_error("invalid Parquet schema or size");
    for(const auto& col:table->columns())if(col->num_chunks()!=1||col->null_count())throw std::runtime_error("invalid Parquet column");
    auto a=std::static_pointer_cast<arrow::StringArray>(table->column(0)->chunk(0));
    auto b=std::static_pointer_cast<arrow::UInt64Array>(table->column(1)->chunk(0));
    auto c=std::static_pointer_cast<arrow::StringArray>(table->column(2)->chunk(0));
    Rows rows;
    for(int64_t i=0;i<table->num_rows();++i)rows.push_back({a->GetString(i),b->Value(i),c->GetString(i)});
    std::sort(rows.begin(),rows.end(),[](const Row& x,const Row& y){
        return std::tie(x.part,x.idx)<std::tie(y.part,y.idx);
    });
    return rows;
}
}
