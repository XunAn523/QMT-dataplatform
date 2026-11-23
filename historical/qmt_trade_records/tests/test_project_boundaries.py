from pathlib import Path


PROJECT = Path(__file__).resolve().parents[1]
REPOSITORY = PROJECT.parents[1]


def test_trade_records_has_isolated_project_categories():
    for name in (
        "collection",
        "contracts",
        "delivery",
        "importer",
        "operations",
        "tests",
        "validation",
    ):
        assert (PROJECT / name / "__init__.py").is_file()
    assert (PROJECT / "migrations" / "postgresql").is_dir()


def test_trade_records_does_not_import_qmt_kline():
    forbidden = "historical." + "qmt_kline"
    for path in PROJECT.rglob("*.py"):
        if any(part.startswith(".venv") for part in path.relative_to(PROJECT).parts):
            continue
        source = path.read_text(encoding="utf-8")
        assert forbidden not in source, path


def test_trade_records_plan_is_owned_by_trade_records_docs():
    plan = (REPOSITORY / "docs" / "historical" / "qmt_trade_records"
            / "20260903_QMT委托成交自动采集入库简要计划.md")
    assert plan.is_file()
