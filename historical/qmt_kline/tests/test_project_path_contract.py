from pathlib import Path
import re


PROJECT = Path(__file__).resolve().parents[1]


def test_project_readme_links_resolve_after_relocation():
    for filename in ("README.md", "PIPELINE.md"):
        document = PROJECT / filename
        for target in re.findall(r"\]\(([^)]+)\)", document.read_text(encoding="utf-8")):
            if target.startswith(("https://", "http://", "#")):
                continue
            relative = target.split("#", 1)[0]
            assert (document.parent / relative).exists(), (filename, target)


def test_qmt_kline_code_is_split_into_project_internal_categories():
    for name in (
        "collection",
        "validation",
        "contracts",
        "delivery",
        "importer",
        "operations",
        "tests",
    ):
        assert (PROJECT / name / "__init__.py").is_file()

    assert not (PROJECT / "downstream").exists()
    for legacy_file in (
        "daily_incremental_collector.py",
        "qmt_trading_calendar_updater.py",
        "validate_daily_run.py",
        "normalize.py",
        "profile_fields.py",
    ):
        assert not (PROJECT / legacy_file).exists()


def test_prototype_outputs_keep_qmt_kline_project_identity():
    prototype_files = (
        "diagnostics/PROTOTYPE_diagnose_qmt_handle_growth.py",
        "diagnostics/PROTOTYPE_diagnose_qmt_handle_growth_routes.py",
        "feasibility/PROTOTYPE_full_market_feasibility.py",
        "feasibility/PROTOTYPE_full_market_weekly_feasibility.py",
        "feasibility/PROTOTYPE_full_market_monthly_feasibility.py",
    )
    for relative in prototype_files:
        source = (PROJECT / "prototypes" / relative).read_text(encoding="utf-8")
        assert "artifacts\\historical" in source
        assert "\\qmt_kline\\evidence\\prototypes" in source
        assert "artifacts\\qmt_" not in source
