#pragma once
#include <stdexcept>
#include <string_view>

namespace qmt::platform {
// Keep the regular and side-by-side smoke endpoints fixed to loopback.
// The client never tries an alternate endpoint on connection failure.
inline constexpr unsigned short mock_port=18766, smoke_port=18767;
inline unsigned short mock_endpoint(std::string_view text){
    if(text=="18766")return mock_port;
    if(text=="18767")return smoke_port;
    throw std::invalid_argument("expected local port 18766 or 18767");
}
}
