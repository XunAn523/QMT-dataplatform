#coding:gbk
"""Evidence-only QMT Parquet/ZSTD probe; never a production dependency."""
from __future__ import print_function

import os
import tempfile
import pandas as pd

RAN = False


def init(C):
    print("[qmt-parquet-probe] waiting for after_init")


def after_init(C):
    global RAN
    if RAN:
        return
    RAN = True
    root = tempfile.mkdtemp(prefix="qmt_parquet_probe_")
    frame = pd.DataFrame({"qmt_symbol": ["688449.SH"],
                          "qmt_index": ["20260828150000"],
                          "open": [1.25], "volume": [100]})
    try:
        import pyarrow.parquet as pq
        for index in range(20):
            path = os.path.join(root, "probe_{:02d}.parquet".format(index))
            frame.to_parquet(path, engine="pyarrow", compression="zstd", index=False)
            restored = pd.read_parquet(path, engine="pyarrow")
            if list(restored.columns) != list(frame.columns):
                raise RuntimeError("column mismatch")
            if restored.astype(str).to_dict("records") != frame.astype(str).to_dict("records"):
                raise RuntimeError("value mismatch")
            metadata = pq.read_metadata(path)
            codecs = set(metadata.row_group(group).column(column).compression
                         for group in range(metadata.num_row_groups)
                         for column in range(metadata.num_columns))
            if codecs != set(["ZSTD"]):
                raise RuntimeError("compression mismatch: {}".format(codecs))
        print("[qmt-parquet-probe] PASS repeats=20 engine=pyarrow "
              "compression=zstd path=" + root)
    except Exception as exc:
        print("[qmt-parquet-probe] FAIL type={} error={}".format(
            type(exc).__name__, str(exc)))


def handlebar(C):
    return None
