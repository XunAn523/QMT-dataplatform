from scripts.verify.verify_legacy_source_baseline import verify


def test_vendored_legacy_data_platform_source_matches_frozen_release() -> None:
    result = verify()
    assert result["file_count"] == 108
    assert result["byte_count"] > 900_000
