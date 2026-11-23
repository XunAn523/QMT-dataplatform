from __future__ import annotations

from ._state import CLIENT, STATE, _Subscription


enable_hello = True


def connect(
    ip: str = "", port: int | None = None, remember_if_success: bool = True
):
    STATE.calls.append(("connect", (ip, port, remember_if_success)))
    if STATE.connect_error is not None:
        raise STATE.connect_error
    STATE.connected = STATE.connect_result
    STATE.stop.clear()
    return CLIENT


def run() -> None:
    STATE.run()


def subscribe_quote(
    stock_code: str,
    period: str = "1d",
    start_time: str = "",
    end_time: str = "",
    count: int = 0,
    callback=None,
):
    if not STATE.connected:
        raise RuntimeError("subscribe_quote requires an active connection")
    STATE.calls.append(
        (
            "subscribe_quote",
            (stock_code, period, start_time, end_time, count),
        )
    )
    if STATE.subscription_results:
        result = STATE.subscription_results.popleft()
        if isinstance(result, BaseException):
            raise result
        if not isinstance(result, int) or isinstance(result, bool) or result <= 0:
            return result
        subscription_id = result
    else:
        subscription_id = STATE.next_subscription_id
        STATE.next_subscription_id += 1
    if subscription_id in STATE.subscriptions:
        return subscription_id
    STATE.subscriptions[subscription_id] = _Subscription(
        symbols=(stock_code,),
        period=period,
        callback=callback,
    )
    return subscription_id


def subscribe_whole_quote(
    code_list: list[str], callback=None, timeout_second: float = 180
):
    if not STATE.connected:
        raise RuntimeError("subscribe_whole_quote requires an active connection")
    normalized = tuple(str(code) for code in code_list)
    STATE.calls.append(
        ("subscribe_whole_quote", (normalized, timeout_second))
    )
    if STATE.subscription_results:
        result = STATE.subscription_results.popleft()
        if isinstance(result, BaseException):
            raise result
        if not isinstance(result, int) or isinstance(result, bool) or result <= 0:
            return result
        subscription_id = result
    else:
        subscription_id = STATE.next_subscription_id
        STATE.next_subscription_id += 1
    if subscription_id in STATE.subscriptions:
        return subscription_id
    STATE.subscriptions[subscription_id] = _Subscription(
        symbols=normalized,
        period="tick",
        callback=callback,
    )
    return subscription_id


def unsubscribe_quote(seq: int):
    STATE.calls.append(("unsubscribe_quote", (seq,)))
    return STATE.subscriptions.pop(seq, None) is not None


def disconnect() -> None:
    STATE.calls.append(("disconnect", ()))
    STATE.connected = False
    STATE.stop.set()
