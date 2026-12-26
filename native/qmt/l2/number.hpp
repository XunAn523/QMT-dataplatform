#pragma once
// Compatibility scalars preserve Python int/float distinctions, including repr
// length: logical history budgets must not depend on C++ object size.
#include <boost/multiprecision/cpp_int.hpp>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <variant>
#include <unordered_map>

namespace qmt::l2 {
using Big = boost::multiprecision::cpp_int;
inline std::string float_repr(double value) {
    if (std::isnan(value)) return "nan";
    if (std::isinf(value)) return value < 0 ? "-inf" : "inf";
    if (value == 0) return std::signbit(value) ? "-0.0" : "0.0";
    char buffer[128];
    auto result = std::to_chars(buffer, buffer + sizeof(buffer), value, std::chars_format::scientific);
    if (result.ec != std::errc{}) throw std::runtime_error("float formatting failed");
    std::string raw(buffer, result.ptr), sign;
    if (raw[0] == '-') { sign = "-"; raw.erase(0, 1); }
    auto at = raw.find('e');
    const int exponent = std::stoi(raw.substr(at + 1));
    std::string digits = raw.substr(0, at);
    if (auto dot = digits.find('.'); dot != std::string::npos) digits.erase(dot, 1);
    if (exponent >= -4 && exponent < 16) {
        const int point = exponent + 1;
        if (point <= 0) return sign + "0." + std::string(-point, '0') + digits;
        if (point >= static_cast<int>(digits.size())) return sign + digits + std::string(point - digits.size(), '0') + ".0";
        digits.insert(point, "."); return sign + digits;
    }
    std::string e = std::to_string(std::abs(exponent));
    if (e.size() < 2) e.insert(0, "0");
    return sign + digits.substr(0, 1) + (digits.size() > 1 ? "." + digits.substr(1) : "") + "e" + (exponent < 0 ? "-" : "+") + e;
}

class Number {
    using Wide = std::shared_ptr<const Big>;
    std::variant<std::int64_t, double, bool, Wide> value_{std::int64_t(0)};
public:
    Number() = default;
    Number(int value) : value_(std::int64_t(value)) {}
    Number(std::int64_t value) : value_(value) {}
    Number(double value) : value_(value) {}
    Number(bool value) : value_(value) {}
    static Number integer(const Big& value) {
        Number n;
        if (value >= INT64_MIN && value <= INT64_MAX) n.value_ = value.convert_to<std::int64_t>();
        else n.value_ = std::make_shared<const Big>(value);
        return n;
    }
    bool floating() const { return std::holds_alternative<double>(value_); }
    bool boolean() const { return std::holds_alternative<bool>(value_); }
    bool small() const { return std::holds_alternative<std::int64_t>(value_); }
    std::int64_t small_value() const { return std::get<std::int64_t>(value_); }
    const Big& wide_value() const { return *std::get<Wide>(value_); }
    Big integer() const {
        if (small()) return std::get<std::int64_t>(value_);
        if (boolean()) return std::get<bool>(value_) ? 1 : 0;
        if (floating()) return Big(std::get<double>(value_));
        return *std::get<Wide>(value_);
    }
    double real() const {
        if (floating()) return std::get<double>(value_);
        if (small()) return static_cast<double>(std::get<std::int64_t>(value_));
        if (boolean()) return std::get<bool>(value_) ? 1.0 : 0.0;
        return std::get<Wide>(value_)->convert_to<double>();
    }
    bool finite() const { return std::isfinite(real()); }
    std::string repr() const {
        if (floating()) return float_repr(real());
        if (boolean()) return std::get<bool>(value_) ? "True" : "False";
        return integer().convert_to<std::string>();
    }
    friend bool operator<(const Number& a, const Number& b) {
        if (a.small() && b.small()) return std::get<std::int64_t>(a.value_) < std::get<std::int64_t>(b.value_);
        if (a.floating() && b.floating()) return a.real() < b.real();
        if (!a.floating() && !b.floating()) return a.integer() < b.integer();
        // Python compares large integers and binary doubles without rounding the integer.
        const Number& integer = a.floating() ? b : a;
        const double floating = a.floating() ? a.real() : b.real();
        if (!std::isfinite(floating)) return a.floating() ? floating < 0 : floating > 0;
        // Every integer in this closed interval is exact in binary64. In
        // particular, price and size checks against zero need no cpp_int.
        if (integer.small()) {
            constexpr std::int64_t exact_limit = std::int64_t{1} << 53;
            const auto n = integer.small_value();
            if (n >= -exact_limit && n <= exact_limit) {
                const auto as_double = static_cast<double>(n);
                return a.floating() ? floating < as_double : as_double < floating;
            }
        }
        const Big truncated(floating); const Big exact = integer.integer();
        if (a.floating()) return truncated < exact || (truncated == exact && floating < 0 && std::trunc(floating) != floating);
        return exact < truncated || (exact == truncated && floating > 0 && std::trunc(floating) != floating);
    }
    friend bool operator==(const Number& a, const Number& b) {
        if (a.small() && b.small()) return a.small_value() == b.small_value();
        if (a.floating() && b.floating()) return a.real() == b.real();
        if (std::isnan(a.real()) || std::isnan(b.real())) return false;
        return !(a < b) && !(b < a);
    }
    friend bool operator>(const Number& a, const Number& b) { return b < a; }
    friend bool operator<=(const Number& a, const Number& b) { return a == b || a < b; }
    friend bool operator>=(const Number& a, const Number& b) { return a == b || b < a; }
    friend Number operator+(const Number& a, const Number& b) {
        if (a.floating() || b.floating()) return a.real() + b.real();
        if (a.small() && b.small()) {
            auto x = std::get<std::int64_t>(a.value_), y = std::get<std::int64_t>(b.value_);
            if (!(y > 0 && x > INT64_MAX - y) && !(y < 0 && x < INT64_MIN - y)) return x + y;
        }
        return integer(a.integer() + b.integer());
    }
    friend Number operator-(const Number& a, const Number& b) {
        if (a.floating() || b.floating()) return a.real() - b.real();
        return integer(a.integer() - b.integer());
    }
};

struct Decimal {
    Big coefficient{};
    int exponent{};
    explicit Decimal(std::string text) {
        bool negative = false;
        if (!text.empty() && (text[0] == '-' || text[0] == '+')) { negative = text[0] == '-'; text.erase(0, 1); }
        auto e = text.find_first_of("eE");
        if (e != std::string::npos) { exponent = std::stoi(text.substr(e + 1)); text.resize(e); }
        auto dot = text.find('.');
        if (dot != std::string::npos) { exponent -= static_cast<int>(text.size() - dot - 1); text.erase(dot, 1); }
        if (text.empty() || text.find_first_not_of("0123456789") != std::string::npos || std::abs(exponent) > 100000)
            throw std::invalid_argument("invalid decimal");
        for (char c : text) coefficient = coefficient * 10 + (c - '0');
        if (negative) coefficient = -coefficient;
    }
    static Big power(int n) { Big result = 1, base = 10; for (; n; n >>= 1, base *= base) if (n & 1) result *= base; return result; }
    void round28() {
        Big positive = coefficient < 0 ? -coefficient : coefficient;
        int extra = static_cast<int>(positive.convert_to<std::string>().size()) - 28;
        if (extra <= 0) return;
        Big unit = power(extra), q = positive / unit, r = positive % unit;
        if (r * 2 > unit || (r * 2 == unit && (q & 1) != 0)) ++q;
        coefficient = coefficient < 0 ? -q : q; exponent += extra;
    }
    double real() const { return std::stod(coefficient.convert_to<std::string>() + "e" + std::to_string(exponent)); }
    bool less(const Decimal& other) const {
        const int common=std::min(exponent,other.exponent);
        return coefficient*power(exponent-common)<other.coefficient*power(other.exponent-common);
    }
    Number exact_integer() const {
        if (exponent >= 0) return Number::integer(coefficient * power(exponent));
        Big unit = power(-exponent);
        if (coefficient % unit != 0) throw std::invalid_argument("fractional share");
        return Number::integer(coefficient / unit);
    }
};

inline Number shares(const Number& value, int scale) {
    if (value.boolean() || !value.finite() || value < Number(0)) throw std::invalid_argument("quantity contract");
    Number result;
    if (!value.floating() || std::trunc(value.real()) == value.real()) result = Number::integer(value.integer() * scale);
    else { Decimal exact(value.repr()); exact.coefficient *= scale; exact.round28(); result = exact.exact_integer(); }
    if (result > Number(std::int64_t(9007199254740991))) throw std::invalid_argument("quantity budget");
    return result;
}

struct PriceGrid {
    Decimal decimal;
    double tick;
    mutable std::unordered_map<std::int64_t,double> cache;
    explicit PriceGrid(const std::string& value) : decimal(value), tick(decimal.real()) {
        if (!std::isfinite(tick) || decimal.less(Decimal("1e-9")) || Decimal("1000000").less(decimal)) throw std::invalid_argument("bounded tick required");
    }
    Number key(const Number& value, bool allow_zero = false) const {
        if (value.boolean() || !value.finite()) throw std::invalid_argument("finite price required");
        if (allow_zero && value == Number(0)) return 0;
        const double price = value.real(), ratio = price / tick;
        if (price <= 0 || !std::isfinite(ratio) || ratio > 9007199254740991.0) throw std::invalid_argument("price budget");
        double rounded = std::floor(ratio), remainder = ratio - rounded;
        if (remainder > .5 || (remainder == .5 && std::fmod(rounded, 2.0) != 0)) rounded += 1;
        const double canonical = rounded * tick;
        auto ulp = [](double x) { return std::nextafter(std::abs(x), std::numeric_limits<double>::infinity()) - std::abs(x); };
        const double tolerance = 4 * std::max(ulp(price), ulp(canonical));
        if (rounded <= 0 || tolerance >= tick / 4 || std::abs(price - canonical) > tolerance) throw std::invalid_argument("off grid");
        return static_cast<std::int64_t>(rounded);
    }
    Number price(const Number& key) const {
        const auto index=key.integer().convert_to<std::int64_t>();
        if(auto found=cache.find(index);found!=cache.end())return found->second;
        auto result=decimal;result.coefficient*=index;result.round28();const double value=result.real();
        if(cache.size()>=4096)cache.clear();cache.emplace(index,value);return value;
    }
};
} // namespace qmt::l2
