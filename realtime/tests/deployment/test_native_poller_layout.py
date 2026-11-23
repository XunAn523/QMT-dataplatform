import pytest
import ast
from pathlib import Path
from realtime.deployment.native_poller import layout, render_ingress, render_unit, render_source_enable


def test_deploy_source_preflight_uses_a_real_sdk_free_cli_option(monkeypatch):
    from realtime.runtime import linux_l2_source
    path = Path(__file__).resolve().parents[3] / "deploy/realtime/linux/deploy_native_poller_isolation.py"
    options = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.List) and len(node.elts) == 4 and isinstance(node.elts[2], ast.Constant) and node.elts[2].value == "realtime.runtime.linux_l2_source":
            options.append(node.elts[3].value)
    assert options == ["--check"]
    monkeypatch.setattr(linux_l2_source.LinuxL2SourceConfig, "from_environment", lambda **kwargs: object())
    assert linux_l2_source.main(options) == 0


def test_source_enable_update_preserves_profile_manifest_and_requires_valid_old_marker():
    previous = f"ENABLE_LINUX_L2_SOURCE_V1 {'a'*40} approved-profile {'c'*64}\n"
    assert render_source_enable(previous, "b"*40) == previous.replace("a"*40, "b"*40)
    for invalid in ("", previous.rstrip(), previous.replace("c"*64, "unknown")):
        with pytest.raises(ValueError):
            render_source_enable(invalid, "b"*40)


def test_four_routes_have_separate_double_replicas_and_no_shared_upstreams():
    entries = layout()
    assert len({e["port"] for e in entries}) == len({e["unit"] for e in entries}) == 8
    assert len({e["route"] for e in entries}) == 4
    for e in entries:
        assert e["replica"] in {0, 1}
        unit = render_unit("[Service]\nExecStart=/old\n", "a"*40, e)
        assert "CPUWeight=10000" in unit
        assert f"DATA_PLATFORM_ORIGINAL_WS_ROUTE={e['route']}" in unit
        assert "BindsTo=\n" in unit and "MemoryMax=1G" in unit


def test_ingress_changes_only_the_original_route_block():
    prefix = "server {\n    listen 192.168.251.1:26001;\n"
    suffix = "\n    location / { proxy_pass http://old_http; }\n}\n"
    original = prefix+"    location ~ ^/ws/(quote|poller/l2/(quote|order|transaction))$ {\n        proxy_pass http://old;\n    }"+suffix
    result = render_ingress(original)
    assert prefix in result and result.endswith(suffix)
    for name in ("quote", "l2quote", "order", "transaction"):
        assert f"upstream data_platform_original_{name}" in result
        assert f"proxy_pass http://data_platform_original_{name};" in result
    with pytest.raises(ValueError):
        render_ingress(result)
