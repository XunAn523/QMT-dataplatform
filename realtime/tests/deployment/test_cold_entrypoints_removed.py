"""Cold features cannot be activated; live source and original adapters remain."""
from pathlib import Path
import importlib.util
import pytest


@pytest.mark.parametrize('role', ['raw-worker', 'archive-worker', 'checkpoint-worker',
    'bar-worker', 'l2-worker', 'fitted-gateway', 'compat-writer', 'ws-gateway'])
def test_retired_roles_reject_before_environment_or_sdk(monkeypatch, role):
    from realtime.runtime import role_service
    monkeypatch.setattr(role_service._Config, 'from_environment',
        lambda: (_ for _ in ()).throw(AssertionError('must reject before config')))
    assert role_service.main(['--role', role, '--check']) == 2


@pytest.mark.parametrize('module', ['realtime.raw_cold.qmt_archive',
    'realtime.cold_api.app', 'realtime.legacy_compat.parquet_checkpoint_service',
    'quant.data_platform.cold_download.app'])
def test_cold_implementations_are_absent(module):
    try:
        assert importlib.util.find_spec(module) is None
    except ModuleNotFoundError:
        pass


def test_live_intraday_storage_and_exception_implementations_remain():
    from realtime.split_runtime.l1_service import run_l1
    from realtime.split_runtime.service import run_lane
    assert callable(run_l1) and callable(run_lane)
