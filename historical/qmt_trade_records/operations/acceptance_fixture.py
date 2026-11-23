"""Synthetic source batches for isolated acceptance; no QMT API is invoked."""
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace as Record

from ..collection.daily_trade_records_collector import collect_daily

ACCOUNTS = ['SYNTHETIC_01', 'SYNTHETIC_02', 'SYNTHETIC_03', 'SYNTHETIC_04']


def build_fixture(root: Path, now: datetime):
    date = now.strftime('%Y%m%d')
    for index, account in enumerate(ACCOUNTS):
        common = dict(m_strAccountID=account, m_strExchangeID='SH',
                      m_strInstrumentID='600000', m_strOrderSysID='SYNTH_ORDER',
                      m_strOrderRef='SYNTH_REF', m_nDirection=48, m_nOffsetFlag=48,
                      m_nOrderPriceType=50, m_strRemark='SYNTHETIC_E2E_NOT_REAL_TRADING')
        order = Record(**common, m_strInsertDate=date, m_strInsertTime='93001',
                       m_nOrderStatus=56, m_nOrderSubmitStatus=51, m_dLimitPrice=10.25,
                       m_nVolumeTotalOriginal=100, m_nVolumeTraded=100,
                       m_nVolumeTotal=0, m_dTradedPrice=10.25, m_dTradeAmount=1025.0,
                       m_dCancelAmount=0.0, m_nErrorID=0, m_strErrorMsg='', m_strCancelInfo='')
        trade = Record(**common, m_strTradeDate=date, m_strTradeTime='93001',
                       m_strTradeID='SYNTH_TRADE', m_dPrice=10.25, m_nVolume=100,
                       m_dTradeAmount=1025.0, m_dCommission=0.5)
        values = {'ACCOUNT': [Record(m_strAccountID=account, m_strTradingDate=date,
                                     m_strStatus='READY')],
                  'ORDER': [order] if index < 2 else [],
                  'DEAL': [trade] if index < 2 else []}
        # Production-format fixture, NOT an early real-account smoke capture.
        # The caller must provide isolated roots and a separate database.
        collect_daily(lambda _a, _t, kind: values[kind], account,
                      'CREDIT' if index < 2 else 'STOCK',
                      str(root / 'source'), str(root / 'state'), now=now)
