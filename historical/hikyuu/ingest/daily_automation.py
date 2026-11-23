"""Calendar gates, phase summaries and durable notification journals."""
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import socket
import time
from urllib.error import URLError

from historical.hikyuu.ingest.daily_scratch_publication import _save
from historical.hikyuu.ingest.daily_market_calendar import valid_open
from historical.hikyuu.ingest.daily_suspension import valid_receipt
from historical.hikyuu.ingest.daily_ack_snapshot import compact
from historical.hikyuu.ingest.market_daily_schedule import PERIODS

ZONE = timezone(timedelta(hours=8))


def today():
    return datetime.now(ZONE)


def calendar_status(evidence):
    day = evidence['trade_day']
    if all(valid_open(evidence, market, day) for market in ('SH', 'SZ', 'BJ')):
        return 'OPEN'
    # Absence alone cannot prove a holiday. Record a skipped/unconfirmed run.
    return 'CALENDAR_UNCONFIRMED'


def summarize(plan, entries, phase):
    holdings = set(plan['holdings'])
    codes = holdings if phase == 'holdings' else {r['symbol'] for r in plan['securities']}
    stock_symbols = {r['symbol'] for r in plan['securities'] if r.get('category') == 'stock'}
    grouped = {}
    for value in entries.values():
        if value['code'] in codes:
            grouped.setdefault(value['code'], []).append(value)
    verified = sum(all(item['status'] == 'SYMBOL_VERIFIED' for item in items) for items in grouped.values())
    suspended = [code for code, items in grouped.items()
                 if code in stock_symbols and all(valid_receipt(item, plan['trade_day']) for item in items)]
    return dict(phase=phase, trade_day=plan['trade_day'], total=len(codes), verified=verified,
                suspended=len(suspended), suspended_symbols=sorted(suspended),
                review=len(grouped)-verified-len(suspended), missing=len(codes)-len(grouped),
                review_symbols=sorted(code for code, items in grouped.items()
                                      if code not in suspended
                                      and any(item['status'] != 'SYMBOL_VERIFIED' for item in items)))


def receipt_activity(plan, entries, phase, directory, cache=None):
    """Count confirmed writes from full durable receipts, never from uploads."""
    codes = set(plan['holdings']) if phase == 'holdings' else {r['symbol'] for r in plan['securities']}
    cache = {} if cache is None else cache
    result = dict(symbols_with_verified=set(), symbols_with_writes=set(), inserted_rows=0,
                  revised_periods=0, unknown_periods=0, unavailable_receipts=0, per_symbol={})
    unavailable_symbols = set()
    for digest, entry in entries.items():
        code = entry.get('code') if isinstance(entry, dict) else None
        if code not in codes:
            continue
        try:
            if not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest):
                raise ValueError('Invalid receipt identity')
            if digest not in cache:
                path = Path(directory) / (digest + '.json')
                if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
                    raise ValueError('Full receipt unavailable')
                full = json.loads(path.read_bytes())
                if compact(full) != entry:
                    raise ValueError('Full receipt differs from snapshot')
                if phase == 'holdings':
                    cache[digest] = full
            else:
                full = cache[digest]
            if compact(full) != entry:
                raise ValueError('Cached receipt differs from snapshot')
            periods = full.get('periods')
            if not isinstance(periods, list) or any(not isinstance(p, dict) for p in periods):
                raise ValueError('Invalid receipt periods')
            tables = [p.get('table') for p in periods]
            if (any(table not in {name for name, _ in PERIODS} for table in tables)
                    or len(tables) != len(set(tables))):
                raise ValueError('Invalid receipt period identities')
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            result['unavailable_receipts'] += 1
            unavailable_symbols.add(code)
            continue
        detail = result['per_symbol'].setdefault(code, dict(verified=set(), suspended=set(), inserted_rows=0, review=set()))
        if not periods and full.get('status') != 'SYMBOL_VERIFIED':
            result['unknown_periods'] += 1
        for item in periods:
            table, status = item.get('table'), item.get('status')
            unknown = item.get('production_writes') == 'UNKNOWN'
            if status == 'VERIFIED':
                inserted, revised = item.get('inserted_this_run'), item.get('mutations_this_run')
                source_rows = item.get('source_rows')
                if (table not in {name for name, _ in PERIODS} or type(inserted) is not int
                        or type(revised) is not int or type(source_rows) is not int
                        or min(inserted, revised) < 0 or source_rows <= 0 or inserted > source_rows):
                    unknown = True
                else:
                    detail['verified'].add(table)
                    result['symbols_with_verified'].add(code)
                    result['inserted_rows'] += inserted
                    result['revised_periods'] += revised
                    detail['inserted_rows'] += inserted
                    if inserted or revised:
                        result['symbols_with_writes'].add(code)
            elif status == 'SUSPENDED_NO_BARS':
                detail['suspended'].add(table)
            else:
                if table:
                    detail['review'].add(table)
            if unknown:
                result['unknown_periods'] += 1
        if periods and full.get('production_writes') == 'UNKNOWN' and not any(
                p.get('production_writes') == 'UNKNOWN' for p in periods):
            result['unknown_periods'] += 1
    short_tables = {name for name, _ in PERIODS[:7]}
    result['symbols_with_day'] = sum('day_k' in value['verified'] for value in result['per_symbol'].values())
    result['symbols_with_short_complete'] = sum(
        short_tables <= value['verified'] and not short_tables.intersection(value['review'] | value['suspended'])
        and code not in unavailable_symbols for code, value in result['per_symbol'].items())
    result['symbols_with_verified'] = len(result['symbols_with_verified'])
    result['symbols_with_writes'] = len(result['symbols_with_writes'])
    result['per_symbol'] = ({code:dict(verified=len(value['verified']), suspended=len(value['suspended']),
                                       inserted_rows=value['inserted_rows'],
                                       review=sorted(value['review']))
                             for code, value in result['per_symbol'].items()} if phase == 'holdings' else {})
    return result


def _definitely_not_sent(exc):
    return (isinstance(exc, URLError) and isinstance(exc.reason, (socket.gaierror, ConnectionRefusedError))) or (
        isinstance(exc, RuntimeError) and
        re.fullmatch(r'WeCom rejected notification: errcode=(45009|-1)', str(exc)) is not None)


REFERENCE_LABELS = {
    'REFERENCE_RUN_FINISHED': '更新已完成',
    'REFERENCE_RUN_FAILED': '更新失败',
    'REFERENCE_RUN_NOT_FINISHED': '更新超时或尚未完成',
    'REFERENCE_TIMER_DISABLED': '更新未启用',
    'REFERENCE_WEEKEND_NOT_SCHEDULED': '当日未安排更新',
    'REFERENCE_UNKNOWN_AT_PLAN': '名单冻结时的更新状态未知',
}


def reference_notice(status):
    labels = REFERENCE_LABELS
    if status not in labels:
        raise ValueError('Unexpected reference status')
    if status == 'REFERENCE_RUN_FINISHED':
        return '基础资料：当日更新已完成。'
    return ('基础资料：' + labels[status] + '（' + status + '）；沿用现有名单，'
            '新增证券可能遗漏，资料需另行核查。')


def notify_once(directory, summary, webhook, sender, *, sleep=time.sleep):
    """Retry only definite non-delivery; never resend an ambiguous request."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / (summary['phase'] + '-notification.json')
    attempts = 0
    if path.exists():
        prior = json.loads(path.read_bytes())
        # A resumed phase may end with useful partial results before it later
        # completes. Each distinct improvement gets one durable correction.
        def observed(item):
            return sum(item.get(key, 0) for key in ('verified', 'suspended', 'review')
                       if type(item.get(key, 0)) is int)
        def improved(old):
            if old.get('notification') != 'SENT':
                return False
            return ((bool(old.get('missing')) and
                     (summary['missing'] == 0 or observed(summary) > observed(old))) or
                    (old.get('status') == 'INCOMPLETE' and
                     summary.get('status') in ('VERIFIED', 'COMPLETED_WITH_SUSPENSIONS')))
        if improved(prior):
            path = directory / (summary['phase'] + '-recovery-notification.json')
            if path.exists():
                prior = json.loads(path.read_bytes())
                if improved(prior):
                    identity = {key:summary.get(key) for key in
                                ('phase','trade_day','total','verified','suspended','review','missing')}
                    digest = hashlib.sha256(json.dumps(identity,sort_keys=True,separators=(',',':')).encode()).hexdigest()
                    path = directory / (summary['phase'] + '-recovery-' + digest + '.json')
                    prior = json.loads(path.read_bytes()) if path.exists() else {}
            else:
                prior = {}
        attempts = prior.get('attempts', 1 if prior else 0)
        if prior and (prior.get('notification') != 'NOT_SENT_RETRYABLE' or attempts >= 3):
            return prior
    label = '持仓股' if summary['phase'] == 'holdings' else '全市场（含持仓）'
    integrated = summary['phase'] == 'market' and 'integrated_recovery' in summary
    missing_label = '未收到回执'
    metrics = summary.get('receipt_activity')
    message = f"Hikyuu {summary['trade_day']} {label}日增\n"
    if isinstance(metrics, dict):
        lower_bound = '至少 ' if metrics['unavailable_receipts'] else ''
        message += (f"已入库：{lower_bound}{metrics['symbols_with_short_complete']}/{summary['total']} 只\n"
                    f"新增：至少 {metrics['inserted_rows']} 行；长周期更新：{metrics['revised_periods']} 次\n")
        if metrics['unknown_periods'] or metrics['unavailable_receipts']:
            message += (f"写入待确认：{metrics['unknown_periods']} 个周期；"
                        f"完整回执不可用 {metrics['unavailable_receipts']} 份，新增数为下限。\n")
    else:
        message += '已入库：未知（完整回执统计不可用）\n'
    message += (f"{('停牌 '+str(summary['suspended'])+'；') if summary.get('suspended') else ''}"
                f"待核查 {summary['review']}（含其他周期）；{missing_label} {summary['missing']}\n"
               f"状态：{summary.get('reason', '阶段处理结束')}\n")
    if integrated:
        recovery = summary['integrated_recovery']
        complete = (isinstance(recovery,dict) and recovery.get('planner_exit') == 0
                    and recovery.get('manager_exit') == 0)
        message += '补采：已核验。\n' if complete else '补采：未完成，需查看补采结果。\n'
        details=summary.get('supplement_details')
        if not complete and isinstance(details,dict):
            parts=[]
            for key,label in (('planner_deferred','待核查计划'),('manager_deferred','未完成补采窗口'),('invalid','异常窗口')):
                value=details.get(key)
                if type(value) is int and value>=0: parts.append(label+' '+str(value))
            dates=details.get('dates')
            if isinstance(dates,list) and dates: parts.append('日期 '+', '.join(dates[:5]))
            symbols=details.get('symbols')
            if isinstance(symbols,list) and symbols: parts.append('证券 '+', '.join(symbols[:5]))
            if parts: message += '补采明细：'+'；'.join(parts)+'。\n'
        if summary.get('status')=='INCOMPLETE': message += '整体日增：未完成。\n'
    if summary.get('reference_status') is not None:
        if summary.get('reference_reconciled') is True:
            message += '基础资料：已完成，新增证券遗漏已核验。\n'
        else:
            message += reference_notice(summary['reference_status']) + '\n'
    observed = summary.get('reference_observed')
    if observed is not None and observed != summary.get('reference_status'):
        if observed not in REFERENCE_LABELS:
            raise ValueError('Unexpected observed reference status')
        message += '基础资料本次状态：' + REFERENCE_LABELS[observed] + '（' + observed + '）。\n'
    message += '入库口径：当日七个短周期均经SQL核验（含原有数据）；长周期另列待核查。'
    if summary.get('suspended'):
        message += '\n停牌：' + ', '.join(summary['suspended_symbols'][:12]) + '（迅投当日停牌快照及零成交）'
    if summary.get('review_symbols'):
        message += '\n待核查：' + ', '.join(summary['review_symbols'][:12])
        if summary['phase'] == 'holdings' and isinstance(metrics, dict):
            detail_bytes = 0
            for code in summary['review_symbols']:
                detail = metrics['per_symbol'].get(code)
                if detail:
                    suspended = f"，停牌 {detail['suspended']} 周期" if detail.get('suspended') else ''
                    line = (f"\n{code}：已核验 {detail['verified']}/12 周期{suspended}，"
                            f"确认新增 {detail['inserted_rows']} 行；待核查 {','.join(detail['review'])}")
                    if detail_bytes + len(line.encode('utf-8')) > 900:
                        message += '\n其余持仓明细见服务器回执。'
                        break
                    message += line
                    detail_bytes += len(line.encode('utf-8'))
    for attempt in range(attempts + 1, 4):
        result = dict(summary, notification='SENDING', attempted_at=today().isoformat(), attempts=attempt)
        _save(path, result)
        try:
            sender(webhook, message)
            result['notification'] = 'SENT'
        except Exception as exc:
            result.update(notification='NOT_SENT_RETRYABLE' if _definitely_not_sent(exc)
                          else 'SEND_FAILED_OR_UNKNOWN', error_type=type(exc).__name__)
        _save(path, result)
        if result['notification'] != 'NOT_SENT_RETRYABLE' or attempt == 3:
            break
        sleep(attempt * 2)
    return result
