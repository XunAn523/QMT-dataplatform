"""Optional WeCom reporting for a daily detail publication; never log credentials."""
import os
import sys
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
from hikyuu_daily_wecom import credential_webhook,send_wecom


def message_for(report):
    status=report.get('status','')
    day=str(report.get('day',''))
    date=day[:4]+'-'+day[4:6]+'-'+day[6:] if len(day)==8 and day.isdecimal() else '未知'
    if status=='TDX_DETAIL_DAILY_PIPELINE_PUBLISHED_AND_VERIFIED':
        groups=report.get('screening_groups',{})
        held=sum(int(v.get('HELD_UNRESOLVED',0)) for v in groups.values())
        counts=report.get('publication_counts',{})
        return '\n'.join(['【Hikyuu 分时分笔日增】','结果：候选数据已入库并核验',
            '交易日期：'+date,'候选单位：'+str(report.get('candidate_units',0)),
            '暂缓单位：'+str(held),'新增单位：'+str(counts.get('INSERTED',0)),
            '复用单位：'+str(counts.get('REUSED',0)),
            '说明：暂缓单位不视为完成；分笔同分钟顺序不保证'])
    lines=['【Hikyuu 分时分笔日增】','结果：需要人工复核','交易日期：'+date,
           '状态：'+str(status),'失败阶段：'+str(report.get('failed_stage','未知'))]
    writes=report.get('production_writes')
    lines.append('本次数据库写入：'+('无' if writes is False else '有' if writes is True else '未知'))
    if report.get('do_not_rerun'):
        lines.append('后续：先核对未完成写入，禁止直接重跑')
    elif report.get('blocked_units'):
        lines.append('阻塞单位：'+str(report['blocked_units']))
    if report.get('report_directory'): lines.append('报告目录：'+str(report['report_directory']))
    return '\n'.join(lines)


def notify(report,environ=None,sender=send_wecom):
    try:
        webhook=credential_webhook(os.environ if environ is None else environ)
        if not webhook: return dict(wecom_notification='NOT_CONFIGURED')
        sender(webhook,message_for(report))
        return dict(wecom_notification='SENT')
    except Exception as exc:
        return dict(wecom_notification='FAILED',wecom_notification_error_type=type(exc).__name__)
