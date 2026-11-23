from __future__ import annotations

from pathlib import Path


class PyArrowParquetBackend:
    """Lazy import keeps QMT capability separate from external Python."""

    engine = "pyarrow"
    engine_status = "EXTERNAL_PYTHON_AVAILABLE"

    def __init__(self) -> None:
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError as exc:
            raise RuntimeError(
                "pyarrow is required for Parquet delivery; this does not prove "
                "QMT built-in Python support"
            ) from exc
        self.pa = pa
        self.pq = pq

    def write(self, frame, path: Path) -> None:
        table = self.pa.Table.from_pandas(frame, preserve_index=False)
        self.pq.write_table(table, path, compression="zstd")

    def read(self, path: Path):
        return self.pq.read_table(path).to_pandas()

    def iter_records(self, path: Path, batch_size: int):
        """Yield bounded record batches without materializing a full DataFrame."""
        parquet = self.pq.ParquetFile(path)
        for batch in parquet.iter_batches(batch_size=batch_size):
            yield batch.to_pylist()

    def iter_frames(self, path: Path, batch_size: int):
        """Yield pandas batches while preserving Parquet column dtypes and order."""
        parquet = self.pq.ParquetFile(path)
        emitted = False
        for batch in parquet.iter_batches(batch_size=batch_size):
            emitted = True
            yield batch.to_pandas()
        if not emitted:
            yield self.pa.Table.from_batches(
                [], schema=parquet.schema_arrow
            ).to_pandas()

    def metadata(self, path: Path) -> dict[str, object]:
        value = self.pq.read_metadata(path)
        compression = sorted({
            value.row_group(group).column(column).compression
            for group in range(value.num_row_groups)
            for column in range(value.num_columns)
        })
        return {"row_groups": value.num_row_groups,
                "parquet_rows": value.num_rows,
                "compression": compression}
