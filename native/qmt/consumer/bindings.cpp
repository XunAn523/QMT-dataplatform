#include <pybind11/pybind11.h>
#include <pybind11/stl.h>
#include "consumer/reader.hpp"
namespace py=pybind11;
using namespace pybind11::literals;
using namespace qmt::consumer;
namespace {
py::object number(const qmt::l2::Number& n){
    if(n.floating())return py::float_(n.real());
    return py::int_(py::str(n.repr()));
}
py::dict convert(const Message& m){
    using qmt::delivery::Kind;
    auto kind=m.kind==Kind::Book?"book":m.kind==Kind::Start?"start":m.kind==Kind::Epoch?"epoch":
              m.kind==Kind::End?"end":"control";
    py::dict d("sequence"_a=m.sequence,"kind"_a=kind,"ready_ticks"_a=m.ready,"usable_ticks"_a=m.usable);
    if(m.book){
        const auto& p=*m.book;
        const auto& b=p.book;
        auto levels=[](const auto& values){
            py::list list;
            for(auto& x:values)list.append(py::make_tuple(number(x.price),number(x.quantity)));
            return py::tuple(list);
        };
        d["book"]=py::dict("symbol"_a=b.symbol,"generation"_a=py::int_(py::str(b.generation.str())),
            "source_session_id"_a=b.session,"book_epoch"_a=p.epoch,"book_sequence"_a=py::int_(py::str(b.book_sequence.str())),
            "quality"_a=p.quality,"quality_reasons"_a=p.reasons,"diagnostic_reasons"_a=p.diagnostics,
            "source_time_ns"_a=b.applied_time,"trigger_source_time_ns"_a=b.trigger_time,
            "sdk_received_time_ns"_a=b.applied_received,"trigger_sdk_received_time_ns"_a=b.trigger_received,
            "bids"_a=levels(b.bids),"asks"_a=levels(b.asks));
    }
    return d;
}
std::vector<Message> take(Reader& r,size_t n,uint64_t us){
    py::gil_scoped_release release;return r.read_batch(n,us);
}
}
PYBIND11_MODULE(qmt_consumer,m){
    py::class_<Reader>(m,"Reader")
      .def("try_read",[](Reader& r)->py::object{
          auto rows=take(r,1,0);if(rows.empty())return py::none();return convert(rows.front());})
      .def("read_batch",[](Reader& r,size_t n,uint64_t us){
          auto rows=take(r,n,us);py::list result;
          for(const auto& row:rows)result.append(convert(row));return result;
      },"max_items"_a=32,"timeout_us"_a=1000)
      .def("stats",[](Reader& r){return py::dict("sequence"_a=r.sequence(),"books"_a=r.books(),
          "ended"_a=r.ended(),"closed"_a=r.closed(),"frequency"_a=qmt::delivery::frequency());})
      .def("close",&Reader::close);
    m.def("open",[](const std::string& channel,std::set<std::string> symbols){
        return std::make_unique<Reader>(channel,std::move(symbols));},"channel"_a,"symbols"_a=std::set<std::string>{});
}
