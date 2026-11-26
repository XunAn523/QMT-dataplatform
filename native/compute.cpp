// Stateless calculation kernels. Mutable market state stays with its Python
// owner; cross the language boundary per batch, not per mapping operation.
#if defined(_MSVC_LANG)
#define DATA_PLATFORM_CXX_VERSION _MSVC_LANG
#else
#define DATA_PLATFORM_CXX_VERSION __cplusplus
#endif
static_assert(DATA_PLATFORM_CXX_VERSION >= 202002L,
              "QMT Data Platform native kernels require C++20 or later");

#include <pybind11/pybind11.h>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <unordered_set>

namespace py = pybind11;

static py::object checked(PyObject* value) {
    if (!value) throw py::error_already_set();
    return py::reinterpret_steal<py::object>(value);
}

static bool less(py::handle a, py::handle b) {
    int result = PyObject_RichCompareBool(a.ptr(), b.ptr(), Py_LT);
    if (result < 0) throw py::error_already_set();
    return result == 1;
}

static std::int64_t price_key(double price, double tick) {
    if (!std::isfinite(price)) throw py::value_error("finite price required");
    if (price <= 0) throw py::value_error("positive price required");
    double ratio = price/tick;
    if (!std::isfinite(ratio) || ratio > 9007199254740991.0)
        throw py::value_error("price key precision budget");
    double lower = std::floor(ratio), fraction = ratio-lower;
    auto key = static_cast<std::int64_t>(lower);
    if (fraction > 0.5 || (fraction == 0.5 && key % 2)) ++key;
    double canonical = static_cast<double>(key)*tick;
    double infinity = std::numeric_limits<double>::infinity();
    double tolerance = 4*std::max(std::nextafter(price, infinity)-price,
                                  std::nextafter(canonical, infinity)-canonical);
    if (key <= 0 || tolerance >= tick/4 || std::abs(price-canonical) > tolerance)
        throw py::value_error("price outside approved grid");
    return key;
}

static py::object encode_price_levels(const py::tuple& rows, double tick, py::handle level_class) {
    if (!std::isfinite(tick) || tick < 1e-9 || tick > 1e6)
        throw py::value_error("bounded explicit tick required");
    auto size = PyTuple_GET_SIZE(rows.ptr());
    auto result = py::reinterpret_steal<py::tuple>(PyTuple_New(size));
    if (!result) throw py::error_already_set();
    py::str price_name("price"), quantity_name("quantity");
    std::unordered_set<std::int64_t> seen;
    seen.reserve(static_cast<std::size_t>(size));
    for (Py_ssize_t i = 0; i < size; ++i) {
        auto row = PyTuple_GET_ITEM(rows.ptr(), i);
        auto price = checked(PyObject_GetAttr(row, price_name.ptr()));
        // Numeric subclasses keep their original Python callback semantics.
        if (!PyLong_CheckExact(price.ptr()) && !PyFloat_CheckExact(price.ptr())) return py::none();
        double value = PyFloat_AsDouble(price.ptr());
        if (PyErr_Occurred()) throw py::error_already_set();
        auto key = price_key(value, tick);
        if (!seen.insert(key).second) throw py::value_error("duplicate normalized price");
        auto quantity = checked(PyObject_GetAttr(row, quantity_name.ptr()));
        if (!PyLong_CheckExact(quantity.ptr()) && !PyFloat_CheckExact(quantity.ptr())) return py::none();
        double q = PyFloat_AsDouble(quantity.ptr());
        if (PyErr_Occurred()) throw py::error_already_set();
        if (!std::isfinite(q) || q < 0) throw py::value_error("invalid native quantity");
        py::int_ encoded(key);
        auto item = PyObject_CallFunctionObjArgs(level_class.ptr(), encoded.ptr(), quantity.ptr(), nullptr);
        if (!item) throw py::error_already_set();
        PyTuple_SET_ITEM(result.ptr(), i, item);
    }
    return result;
}

static py::tuple normalize_quantity_levels(const py::object& rows, int scale,
                                           py::handle level_class, py::handle fallback) {
    if (scale != 1 && scale != 100) throw py::value_error("approved quantity scale required");
    py::list result;
    py::str price_name("price"), quantity_name("quantity");
    py::int_ scale_object(scale);
    for (auto row : rows) {
        auto quantity = checked(PyObject_GetAttr(row.ptr(), quantity_name.ptr()));
        py::object normalized;
        // Convert common integral values entirely in C++. Fractions use the
        // original Decimal(str(value)) path, never a binary float rounding.
        if (PyLong_CheckExact(quantity.ptr()) || PyFloat_CheckExact(quantity.ptr())) {
            double value = PyFloat_AsDouble(quantity.ptr());
            if (PyErr_Occurred()) throw py::error_already_set();
            if (std::isfinite(value) && value >= 0 && value <= 9007199254740991.0 && std::floor(value) == value) {
                auto shares = static_cast<std::uint64_t>(value)*static_cast<std::uint64_t>(scale);
                if (shares <= 9007199254740991ULL) normalized = py::int_(shares);
            }
        }
        if (!normalized)
            normalized = checked(PyObject_CallFunctionObjArgs(fallback.ptr(), quantity.ptr(), scale_object.ptr(), nullptr));
        auto price = checked(PyObject_GetAttr(row.ptr(), price_name.ptr()));
        auto item = checked(PyObject_CallFunctionObjArgs(level_class.ptr(), price.ptr(), normalized.ptr(), nullptr));
        result.append(item);
    }
    return py::tuple(result);
}

static py::tuple build_price_book(const py::object& levels) {
    py::dict values;
    py::str quantity_name("quantity"), price_name("price");
    py::int_ zero(0);
    Py_ssize_t nonzero = 0;
    // py::object avoids the iterable type caster's extra __iter__ call.
    // Consume caller input exactly once, including custom tuple subclasses.
    for (auto level : levels) {
        auto quantity = checked(PyObject_GetAttr(level.ptr(), quantity_name.ptr()));
        int keep = PyObject_RichCompareBool(quantity.ptr(), zero.ptr(), Py_NE);
        if (keep < 0) throw py::error_already_set();
        if (keep) {
            auto price = checked(PyObject_GetAttr(level.ptr(), price_name.ptr()));
            if (PyDict_SetItem(values.ptr(), price.ptr(), quantity.ptr()) < 0)
                throw py::error_already_set();
            ++nonzero;
        }
    }
    // One hash-table write per nonzero input, just like the Python reference.
    if (PyDict_Size(values.ptr()) != nonzero)
        throw py::value_error("L2 snapshot contains duplicate price level");
    auto prices = checked(PyDict_Keys(values.ptr()));
    if (PyList_Sort(prices.ptr()) < 0) throw py::error_already_set();
    return py::make_tuple(values, prices);
}

static py::list top_price_levels(const py::dict& values, const py::list& prices,
                                 Py_ssize_t depth, bool reverse) {
    if (depth < 0) throw py::value_error("depth must not be negative");
    auto size = PyList_GET_SIZE(prices.ptr());
    depth = std::min(depth, size);
    auto result = py::reinterpret_steal<py::list>(PyList_New(depth));
    if (!result) throw py::error_already_set();
    for (Py_ssize_t i = 0; i < depth; ++i) {
        auto price = PyList_GET_ITEM(prices.ptr(), reverse ? size-1-i : i);
        auto quantity = PyDict_GetItemWithError(values.ptr(), price);
        if (!quantity) {
            if (PyErr_Occurred()) throw py::error_already_set();
            throw py::value_error("price index is inconsistent");
        }
        auto row = PyTuple_Pack(2, price, quantity);
        if (!row) throw py::error_already_set();
        PyList_SET_ITEM(result.ptr(), i, row);
    }
    return result;
}

static py::list project_side(const py::sequence& rows, Py_ssize_t depth,
                             py::handle level_key, py::handle price_key, py::handle quantity_key) {
    auto available = rows.size();
    auto result = py::reinterpret_steal<py::list>(PyList_New(depth));
    if (!result) throw py::error_already_set();
    py::float_ zero(0.0);
    for (Py_ssize_t i = 0; i < depth; ++i) {
        py::object price = zero, quantity = zero;
        if (static_cast<py::size_t>(i) < available) {
            auto row = rows[i];
            price = row[py::int_(0)];
            quantity = row[py::int_(1)];
        }
        py::dict value;
        py::int_ level(i+1);
        if (PyDict_SetItem(value.ptr(), level_key.ptr(), level.ptr()) < 0 ||
            PyDict_SetItem(value.ptr(), price_key.ptr(), price.ptr()) < 0 ||
            PyDict_SetItem(value.ptr(), quantity_key.ptr(), quantity.ptr()) < 0)
            throw py::error_already_set();
        PyList_SET_ITEM(result.ptr(), i, value.release().ptr());
    }
    return result;
}

static py::tuple project_levels(const py::sequence& bids, const py::sequence& asks, Py_ssize_t depth) {
    if (depth < 1 || depth > 4096) throw py::value_error("projection depth must be 1..4096");
    py::str level("level"), price("price"), quantity("quantity");
    return py::make_tuple(project_side(bids, depth, level, price, quantity),
                          project_side(asks, depth, level, price, quantity));
}

static py::tuple reduce_rollup(const py::tuple& bars, py::object zero) {
    auto size = PyTuple_GET_SIZE(bars.ptr());
    if (size == 0 || size > 61) throw py::value_error("rollup requires 1..61 validated bars");
    // Reuse identifiers across the batch; attr("name") would construct new
    // Python strings on every iteration and overwhelm these small kernels.
    py::str high_name("high"), low_name("low"), volume_name("volume"), amount_name("amount");
    auto first = PyTuple_GET_ITEM(bars.ptr(), 0);
    auto high = checked(PyObject_GetAttr(first, high_name.ptr()));
    auto low = checked(PyObject_GetAttr(first, low_name.ptr()));
    py::object volume = zero, amount = zero;
    // Decimal arithmetic runs in the caller's context. Python objects require
    // the GIL; each symbol-affine process owns its independent calculation.
    for (Py_ssize_t i = 0; i < size; ++i) {
        auto bar = PyTuple_GET_ITEM(bars.ptr(), i);
        auto h = checked(PyObject_GetAttr(bar, high_name.ptr()));
        auto l = checked(PyObject_GetAttr(bar, low_name.ptr()));
        if (less(high, h)) high = std::move(h);
        if (less(l, low)) low = std::move(l);
        auto v = checked(PyObject_GetAttr(bar, volume_name.ptr()));
        auto a = checked(PyObject_GetAttr(bar, amount_name.ptr()));
        volume = checked(PyNumber_Add(volume.ptr(), v.ptr()));
        amount = checked(PyNumber_Add(amount.ptr(), a.ptr()));
    }
    return py::make_tuple(high, low, volume, amount);
}

PYBIND11_MODULE(_native, m) {
    m.doc() = "Exact L1 reductions and batch L2 calculation primitives";
    m.attr("ABI_REVISION") = 1;
    m.attr("CXX_STANDARD") = 20;
    m.attr("CXX_VERSION") = DATA_PLATFORM_CXX_VERSION;
    m.def("build_price_book", &build_price_book);
    m.def("top_price_levels", &top_price_levels);
    m.def("project_levels", &project_levels);
    m.def("encode_price_levels", &encode_price_levels);
    m.def("normalize_quantity_levels", &normalize_quantity_levels);
    m.def("reduce_rollup", &reduce_rollup, py::arg("bars"),
          py::arg("zero") = py::module_::import("decimal").attr("Decimal")(0));
}
