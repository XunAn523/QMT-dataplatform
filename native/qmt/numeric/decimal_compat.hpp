#pragma once
#include <algorithm>
#include <cstdint>
#include <mpdecimal.h>
#include <stdexcept>
#include <string>
#include <utility>

namespace qmt::numeric {
struct Context {
    mpd_context_t value{};
    explicit Context(int precision = 28) {
        mpd_defaultcontext(&value);
        value.prec = precision;
        value.emax = 999999;
        value.emin = -999999;
        value.round = MPD_ROUND_HALF_EVEN;
        value.clamp = 0;
        value.traps = MPD_Invalid_operation | MPD_Division_by_zero | MPD_Overflow;
        value.status = 0;
    }
    static void check(uint32_t flags) {
        if (flags & MPD_Malloc_error)
            throw std::bad_alloc();
        if (flags & MPD_IEEE_Invalid_operation)
            throw std::domain_error("InvalidOperation");
        if (flags & MPD_Division_by_zero)
            throw std::domain_error("DivisionByZero");
        if (flags & MPD_Overflow)
            throw std::overflow_error("Overflow");
    }
};
class Decimal {
    mpd_t *value_{};

  public:
    Decimal() : Decimal("0") {}
    explicit Decimal(const std::string &input) {
        value_ = mpd_qnew();
        if (!value_)
            throw std::bad_alloc();
        auto begin = input.find_first_not_of(" \t\r\n\v\f"), end = input.find_last_not_of(" \t\r\n\v\f");
        std::string text = begin == std::string::npos ? "" : input.substr(begin, end - begin + 1);
        text.erase(std::remove(text.begin(), text.end(), '_'), text.end());
        uint32_t flags = 0;
        mpd_qset_string_exact(value_, text.c_str(), &flags);
        try {
            Context::check(flags);
        } catch (...) {
            mpd_del(value_);
            value_ = nullptr;
            throw;
        }
    }
    explicit Decimal(std::int64_t v) : Decimal(std::to_string(v)) {}
    ~Decimal() {
        if (value_)
            mpd_del(value_);
    }
    Decimal(const Decimal &other) {
        value_ = mpd_qnew();
        if (!value_)
            throw std::bad_alloc();
        uint32_t flags = 0;
        mpd_qcopy(value_, other.value_, &flags);
        try {
            Context::check(flags);
        } catch (...) {
            mpd_del(value_);
            throw;
        }
    }
    Decimal(Decimal &&other) noexcept : value_(std::exchange(other.value_, nullptr)) {}
    Decimal &operator=(Decimal other) noexcept {
        std::swap(value_, other.value_);
        return *this;
    }
    bool finite() const { return mpd_isfinite(value_) != 0; }
    bool zero() const { return mpd_iszero(value_) != 0; }
    bool integer() const { return finite() && mpd_isinteger(value_) != 0; }
    std::int64_t exponent() const { return value_->exp; }
    std::int64_t adjusted() const { return value_->exp + value_->digits - 1; }
    std::string str() const {
        char *s = mpd_to_sci(value_, 1);
        if (!s)
            throw std::bad_alloc();
        std::string out(s);
        mpd_free(s);
        return out;
    }
    std::string fixed() const {
        Context c;
        uint32_t status = 0;
        char *text = mpd_qformat(value_, "f", &c.value, &status);
        try {
            Context::check(status);
        } catch (...) {
            if (text)
                mpd_free(text);
            throw;
        }
        if (!text)
            throw std::bad_alloc();
        std::string result(text);
        mpd_free(text);
        return result;
    }
    using Operation = void (*)(mpd_t *, const mpd_t *, const mpd_t *, const mpd_context_t *, uint32_t *);
    Decimal operation(const Decimal &other, Operation f, int precision = 28,
                      uint32_t *observed = nullptr) const {
        Decimal result;
        Context context(precision);
        uint32_t flags = 0;
        f(result.value_, value_, other.value_, &context.value, &flags);
        if (observed)
            *observed = flags;
        Context::check(flags);
        return result;
    }
    Decimal add(const Decimal &b, int p = 28) const { return operation(b, mpd_qadd, p); }
    Decimal sub(const Decimal &b, int p = 28) const { return operation(b, mpd_qsub, p); }
    Decimal mul(const Decimal &b, int p = 28) const { return operation(b, mpd_qmul, p); }
    Decimal div(const Decimal &b, int p = 28) const { return operation(b, mpd_qdiv, p); }
    Decimal scaleb(int e, int p = 128) const { return operation(Decimal(std::int64_t(e)), mpd_qscaleb, p); }
    friend bool operator==(const Decimal &a, const Decimal &b) {
        if (mpd_isqnan(a.value_) || mpd_isqnan(b.value_))
            return false;
        uint32_t flags = 0;
        auto n = mpd_qcmp(a.value_, b.value_, &flags);
        Context::check(flags);
        return n == 0;
    }
    friend bool operator<(const Decimal &a, const Decimal &b) {
        uint32_t flags = 0;
        auto n = mpd_qcmp(a.value_, b.value_, &flags);
        Context::check(flags);
        return n < 0;
    }
    friend bool operator>(const Decimal &a, const Decimal &b) { return b < a; }
    friend bool operator<=(const Decimal &a, const Decimal &b) { return a == b || a < b; }
    friend bool operator>=(const Decimal &a, const Decimal &b) { return a == b || a > b; }
};
} // namespace qmt::numeric
