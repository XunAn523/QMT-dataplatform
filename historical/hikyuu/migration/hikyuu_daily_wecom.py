"""Send concise Hikyuu daily outcomes to the existing WeCom robot."""
import json
import os
from pathlib import Path
import urllib.request
from urllib.parse import urlparse


CREDENTIAL_NAME = 'wecom_webhook'
SUCCESS_STATUS = 'HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED'
METADATA_SUCCESS_STATUS = 'HIKYUU_DAILY_METADATA_PUBLISHED_AND_EXACTLY_VERIFIED'
NO_NEW_STATUS = 'HIKYUU_DAILY_NO_NEW_KLINE_DATES_METADATA_VERIFIED_NO_WRITES'
FUND_SUCCESS_STATUS = 'HIKYUU_FUND_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED'


def credential_webhook(environ=None):
    """Read the systemd credential without copying it into process arguments."""
    environ = os.environ if environ is None else environ
    directory = environ.get('CREDENTIALS_DIRECTORY', '').strip()
    if not directory:
        return ''
    path = Path(directory) / CREDENTIAL_NAME
    size = path.stat().st_size
    if size <= 0 or size > 4096:
        raise ValueError('WeCom systemd credential has an invalid size')
    return path.read_text(encoding='utf-8').strip()


def send_wecom(webhook_url, content):
    parsed = urlparse(webhook_url)
    if (parsed.scheme != 'https' or parsed.hostname != 'qyapi.weixin.qq.com'
            or parsed.path != '/cgi-bin/webhook/send'):
        raise ValueError('invalid WeCom group robot webhook endpoint')
    payload = json.dumps({
        'msgtype': 'text', 'text': {'content': content},
    }, ensure_ascii=False).encode('utf-8')
    request = urllib.request.Request(
        webhook_url, data=payload,
        headers={'Content-Type': 'application/json'}, method='POST')
    with urllib.request.urlopen(request, timeout=3) as response:
        result = json.loads(response.read().decode('utf-8'))
    if result.get('errcode') != 0:
        raise RuntimeError(
            'WeCom rejected notification: errcode={}'.format(
                result.get('errcode')))


def _date_text(values):
    values = list(values or [])
    if not values:
        return '无'
    if len(values) == 1:
        return str(values[0])
    return '{} 至 {}（{}日）'.format(values[0], values[-1], len(values))


def _period_lines(periods):
    lines = []
    for name in ('DAY', '1MIN', '5MIN', 'WEEK', 'MONTH', 'QUARTER', 'YEAR',
                 '15MIN', '30MIN', '60MIN'):
        item = periods.get(name, {})
        if item and (item.get('stock_rows', 0) or item.get('index_rows', 0) or item.get('fund_rows',0)):
            parts = (['股票 {}'.format(item.get('stock_rows',0)), '指数 {}'.format(item.get('index_rows',0))]
                     if item.get('stock_rows',0) or item.get('index_rows',0) else [])
            if item.get('fund_rows',0):
                parts.append('基金 {}'.format(item['fund_rows']))
            lines.append(name+'：'+' / '.join(parts))
            variants = int(item.get('equity_clock_variant_sessions', 0))
            if variants:
                lines.append('TDX 时标差异：{} 股票 {} 个证券日（原样保留）'.format(
                    name, variants))
            counts = int(item.get('fund_nonstandard_session_counts',0))
            if counts:
                lines.append('TDX 条数差异：{} 基金 {} 个证券日（原样保留）'.format(name,counts))
            if item.get('fund_source_issues',0):
                lines.append('TDX 原生数值异常：{} 基金 {} 条（原样保留）'.format(name,item['fund_source_issues']))
    return lines


def _reference_lines(report):
    directory = report.get('stock_directory') or {}
    lines = (['证券目录：新增股票 {}'.format(directory['inserted_rows'])]
             if directory.get('inserted_rows') else [])
    value = report.get('reference_updates') or {}
    weight = int(value.get('weight_inserted_rows') or 0) + int(
        value.get('weight_updated_rows') or 0)
    finance = int(value.get('finance_inserted_rows') or 0) + int(
        value.get('finance_updated_rows') or 0)
    if not weight and not finance:
        return lines
    return lines + ['基础资料：权息 {} / 当前财务 {}'.format(weight, finance)]


def message_for(report):
    status = str(report.get('status', 'UNKNOWN'))
    dates = _date_text(report.get('accepted_dates'))
    if status in (SUCCESS_STATUS,FUND_SUCCESS_STATUS):
        fund = report if status==FUND_SUCCESS_STATUS else report.get('funds')
        merged = {name:dict(value) for name,value in report.get('periods',{}).items()}
        if fund is not None:
            for name,value in fund.get('periods',{}).items():
                merged.setdefault(name,{})['fund_rows']=value.get('fund_rows',0)
                merged[name]['fund_nonstandard_session_counts']=value.get('nonstandard_session_counts',0)
                merged[name]['fund_source_issues']=value.get('source_issues',0)
        if not report.get('accepted_dates') and fund:
            dates = _date_text(fund.get('accepted_dates'))
        lines = [
            '【Hikyuu 日增】',
            '结果：入库并精确核验完成',
            ('行情源：Hikyuu 官方采集链 / TDX（基金）' if status==FUND_SUCCESS_STATUS else
             '行情源：Hikyuu 官方采集链 / TDX（股票、指数和基金）' if fund else
             '行情源：Hikyuu 官方采集链 / TDX（股票和指数）'),
            '交易日期：{}'.format(dates),
            *_period_lines(merged),
            *_reference_lines(report),
            '步骤：完成 {} / 新增 {} / 复用 {}'.format(
                report.get('completed_steps', 0)+(fund.get('completed_steps',0) if fund and fund is not report else 0),
                report.get('inserted_steps', 0)+(fund.get('inserted_steps',0) if fund and fund is not report else 0),
                report.get('reused_steps', 0)+(fund.get('reused_steps',0) if fund and fund is not report else 0)),
        ]
        if fund:
            if fund.get('accepted_dates') and fund.get('accepted_dates') != report.get('accepted_dates'):
                lines.append('基金补追日期：'+_date_text(fund['accepted_dates']))
            lines.append('基金水位：{} / 暂缓身份 {}'.format(fund.get('through','未知'),len(fund.get('held_identities',[]))))
        watermarks = report.get('market_last_date') or {}
        if watermarks:
            lines.append('市场水位：{}'.format(' / '.join(
                '{} {}'.format(name, watermarks[name])
                for name in ('BJ', 'SH', 'SZ') if name in watermarks)))
        return '\n'.join(lines)
    if status == METADATA_SUCCESS_STATUS:
        return '\n'.join([
            '【Hikyuu 日增】',
            '结果：基础资料更新并精确核验完成',
            '来源：Hikyuu 官方采集链 / TDX',
            *_reference_lines(report),
        ])
    if status in ('REFERENCE_ONLY_DIRECTORY_RETRY_PENDING', 'REFERENCE_ONLY_UPDATES_RETRY_PENDING'):
        updates = report.get('reference_updates') or {}
        scopes = updates.get('scopes') or {}
        def pending_count(name):
            scope = scopes.get(name) or {}
            if scope.get('status') in ('REFERENCE_SCOPE_REVIEW_PENDING', 'REFERENCE_UPDATES_RETRY_PENDING'):
                return '阶段待核对，数量未知'
            return str(updates.get(name + '_held_source_failures', 0))
        return '\n'.join([
            '【Hikyuu 非行情日增】',
            '结果：部分来源等待补偿',
            '状态：{}'.format(status),
            *(['证券目录：等待补偿'] if status == 'REFERENCE_ONLY_DIRECTORY_RETRY_PENDING' else []),
            '财务来源待补偿：{}'.format(pending_count('finance')),
            '权息来源待补偿：{}'.format(pending_count('weight')),
            *_reference_lines(report),
        ])
    writes = report.get('production_writes')
    writes_text = {True: '有', False: '无', None: '未知'}.get(writes, '未知')
    lines = [
        '【Hikyuu 日增】',
        '结果：需要人工复核',
        '状态：{}'.format(status),
        '交易日期：{}'.format(dates),
        '本次数据库写入：{}'.format(writes_text),
    ]
    error_type = report.get('error_type')
    if error_type:
        lines.append('错误类型：{}'.format(error_type))
    if report.get('failed_stage') == 'kline_prepare':
        lines.append('失败阶段：K线数据准备，尚未发布行情')
    stage_text = {
        'stock_directory': '新证券目录证据核验或同步，尚未发布行情',
        'unresolved_prior_write': '此前写入尚未完成核验，已阻止自动重跑',
        'metadata_preflight': '基础资料准备，尚未发布本次更新',
        'metadata_publish': '基础资料发布',
        'kline_preflight': '行情发布前检查',
        'kline_publish': '行情写入或精确回读',
        'client_verify': 'Hikyuu 客户端核验',
        'market_watermark': '市场水位更新或发布回执保存',
        'fund_prepare': '基金来源准备，尚未发布本次基金行情',
        'fund_preflight': '基金发布前的许可客户端检查',
        'fund_publish': '基金写入或精确回读',
        'fund_client_verify': '基金 Hikyuu 客户端核验',
        'fund_unresolved_prior_write': '此前基金写入尚未核验，已阻止自动重跑',
    }.get(report.get('failed_stage'))
    if stage_text:
        lines.append('失败阶段：' + stage_text)
    if report.get('error_category') == 'TRANSIENT_READ_EXHAUSTED':
        lines.append('原因：只读采集网络故障，有界自动重试已耗尽')
    # Keep arbitrary exception strings (URLs, credentials, SQL) out of messages.
    if report.get('reference_updates'):
        lines.extend(_reference_lines(report))
    if report.get('do_not_rerun') is True:
        lines.append('后续：先核对未完成写入，禁止直接重跑')
    elif report.get('do_not_rerun') is False:
        lines.append('后续：本轮已停止，排除原因后可重跑；当前没有自动重跑')
    blockers = report.get('blockers', {})
    for item in blockers.get('directory', [])[:3]:
        lines.append('目录待核对：{}{} {}（{}）'.format(
            item.get('market',''), item.get('code',''),
            item.get('name',item.get('source_name','')), item.get('issue','')))
    for conflict in blockers.get('target_conflicts', [])[:3]:
        lines.append('行情目标冲突：' + str(conflict))
    core = report.get('stock_index_result',{})
    if core.get('status')==SUCCESS_STATUS:
        lines.append('股票和指数：本次已发布并核验；基金尚未完成')
    report_directory = (report.get('report_directory')
                        or report.get('plan_directory'))
    if report_directory:
        lines.append('报告目录：{}'.format(report_directory))
    return '\n'.join(lines)


def notify_result(report, *, execute, environ=None, sender=send_wecom):
    """Return sanitized notification fields; never change business outcome."""
    if not execute or report.get('status') == NO_NEW_STATUS:
        return {}
    status = str(report.get('status', ''))
    should_notify = (status in {SUCCESS_STATUS, METADATA_SUCCESS_STATUS,FUND_SUCCESS_STATUS}
                     or status.endswith('REQUIRES_REVIEW'))
    if not should_notify:
        return {}
    try:
        webhook = credential_webhook(environ)
        if not webhook:
            return {'wecom_notification': 'NOT_CONFIGURED'}
        sender(webhook, message_for(report))
        return {'wecom_notification': 'SENT'}
    except Exception as exc:
        return {
            'wecom_notification': 'FAILED',
            'wecom_notification_error_type': type(exc).__name__,
        }
