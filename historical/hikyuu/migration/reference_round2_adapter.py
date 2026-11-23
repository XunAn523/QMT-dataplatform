"""Convert round2 bars for the existing, read-only stock admission checks.

This module does not install or select a production client. Callers must own
both connections and explicitly opt in after verifying their dependencies.
"""
import datetime as dt
import math
import sys
from pathlib import Path
from zoneinfo import ZoneInfo


_PERIODS = {9: 'day', 8: '1m', 0: '5m'}
_ZONE = ZoneInfo('Asia/Shanghai')


class ReferenceSDKUnavailable(ConnectionError):
    """The separate native-bar SDK is missing or did not pass its pin."""


def connect_reference_round2(connect_reference, host, port, *, round2_factory=None, sdk_root=None):
    """Open independent identity and native-bar connections for admission only.

    The caller explicitly opts in after installing and verifying the SDK; this
    function does not change the scheduled reference service or write a DB.
    """
    if round2_factory is None:
        try:
            from importlib.metadata import distribution, version
            if sdk_root is not None:
                from stage_reference_round2_sdk import verify_overlay
                root = str(verify_overlay(sdk_root))
                sys.dont_write_bytecode = True
                if root not in sys.path:
                    # The overlay cannot replace the pinned Hikyuu packages.
                    sys.path.append(root)
            if version('tdxhub-sdk') != '0.5.1':
                raise ValueError('Unreviewed tdxhub SDK version')
            if sdk_root is not None and version('tenacity') != '9.2.1':
                raise ValueError('Unreviewed round2 retry dependency')
            if sdk_root is not None and any(
                    Path(distribution(name).locate_file('')).resolve() != Path(root)
                    for name in ('tdxhub-sdk', 'tenacity')):
                raise ValueError('Round2 dependencies are not from the isolated overlay')
            from tdxhub.tdx.round2 import Round2Client
        except (ImportError, OSError, ValueError) as exc:
            raise ReferenceSDKUnavailable('Round2 SDK validation failed') from exc
        round2_factory = Round2Client
    reference = connect_reference()
    bars = None
    try:
        bars = round2_factory(raise_exception=True, connect_timeout=5.0)
        if not bars.connect(host, port, time_out=5.0):
            raise ConnectionError('Round2 TDX connection unavailable')
        return ReferenceRound2Adapter(reference, bars)
    except BaseException:
        if bars is not None:
            try:
                bars.disconnect()
            except Exception:
                pass
        try:
            reference.disconnect()
        except Exception:
            pass
        raise


class ReferenceRound2Adapter:
    def __init__(self, reference_client, bars_client):
        self.reference_client = reference_client
        self.bars_client = bars_client

    def get_finance_info(self, market, code):
        return self.reference_client.get_finance_info(market, code)

    def get_security_bars(self, category, market, code, start, count):
        return self._bars(category, market, code, start, count, False)

    def get_index_bars(self, category, market, code, start, count):
        return self._bars(category, market, code, start, count, True)

    def _bars(self, category, market, code, start, count, index):
        if category not in _PERIODS:
            raise ValueError('Unsupported round2 admission period')
        if type(start) is not int or type(count) is not int or start < 0 or count < 1:
            raise ValueError('Invalid round2 pagination')
        frame = self.bars_client.get_security_bars(
            _PERIODS[category], market, code, start, count, index=index)
        required = {'time', 'open', 'high', 'low', 'close', 'amount', 'vol'}
        if not hasattr(frame, 'columns') or not required.issubset(frame.columns):
            raise ValueError('Round2 returned unexpected columns')
        records = frame.to_dict(orient='records')
        if len(records) > count:
            raise ValueError('Round2 returned more rows than requested')
        rows, previous = [], None
        for item in records:
            moment = item['time']
            if hasattr(moment, 'to_pydatetime'):
                moment = moment.to_pydatetime()
            if isinstance(moment, str):
                try:
                    moment = dt.datetime.fromisoformat(moment)
                except ValueError as exc:
                    raise ValueError('Round2 returned an invalid timestamp') from exc
            if not isinstance(moment, (dt.date, dt.datetime)):
                raise ValueError('Round2 returned an invalid timestamp')
            if isinstance(moment, dt.datetime):
                if moment.tzinfo is not None:
                    moment = moment.astimezone(_ZONE).replace(tzinfo=None)
            else:
                moment = dt.datetime.combine(moment, dt.time())
            if moment.second or moment.microsecond or (category == 9 and moment.time() != dt.time()):
                raise ValueError('Round2 timestamp has unexpected precision')
            if previous is not None and moment <= previous:
                raise ValueError('Round2 timestamps are unordered or duplicated')
            previous = moment
            row = dict(year=moment.year, month=moment.month, day=moment.day,
                       hour=moment.hour, minute=moment.minute)
            for field in ('open', 'high', 'low', 'close', 'amount', 'vol'):
                value = float(item[field])
                if not math.isfinite(value):
                    raise ValueError('Round2 returned a non-finite value')
                row[field] = value
            rows.append(row)
        return rows

    def disconnect(self):
        try:
            self.bars_client.disconnect()
        finally:
            self.reference_client.disconnect()
