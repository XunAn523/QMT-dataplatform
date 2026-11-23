"""因子相关性矩阵 — 截面相关分析。

计算指定日期截面上多因子间的 Pearson / Spearman 相关矩阵。
用于冗余因子检测和因子组合优化。
"""


from quant.factor_platform.evaluation.base import pearson_corr, spearman_corr


def factor_correlation_matrix(
    client,
    date_val,
    factor_names: list[str],
    method: str = "spearman",
) -> dict:
    """计算指定日期截面上所有因子间的相关矩阵。

    Args:
        client: DataClient 实例
        date_val: 截面日期（date 或 str）
        factor_names: 因子名列表（≥ 2 个）
        method: "pearson" 或 "spearman"

    Returns:
        {
            "date": "2026-05-28",
            "method": "spearman",
            "matrix": [
                {"factor_a": "momentum_20d", "factor_b": "volatility_20d", "correlation": -0.12},
                ...
            ]
        }

    Raises:
        ValueError: factor_names < 2
    """
    if len(factor_names) < 2:
        raise ValueError("至少需要 2 个因子")

    # 拉取每个因子的截面值
    factor_vals: dict[str, list[float]] = {}
    symbols_set: set[str] | None = None

    for name in factor_names:
        df = client.get_factors(date_val, [name])
        if df.is_empty():
            factor_vals[name] = []
            continue

        vals: dict[str, float] = {}
        for row in df.iter_rows(named=True):
            sym = row["symbol"]
            fv = row["factor_value"]
            if fv is not None:
                vals[sym] = fv

        if symbols_set is None:
            symbols_set = set(vals.keys())
        else:
            symbols_set &= set(vals.keys())

        factor_vals[name] = vals

    if symbols_set is None or len(symbols_set) < 10:
        return {"date": str(date_val), "method": method, "matrix": []}

    # 按共同 symbol 对齐：只取两个因子都有值的 symbol
    fn = spearman_corr if method == "spearman" else pearson_corr

    matrix: list[dict] = []
    for i, fa in enumerate(factor_names):
        fa_vals = factor_vals.get(fa, {})
        for j in range(i + 1, len(factor_names)):
            fb = factor_names[j]
            fb_vals = factor_vals.get(fb, {})
            # 取两因子共同的 symbol（交集），缺失不填 0
            pair_common = sorted(set(fa_vals.keys()) & set(fb_vals.keys()))
            if len(pair_common) < 10:
                continue
            fa_arr = [fa_vals[s] for s in pair_common]
            fb_arr = [fb_vals[s] for s in pair_common]
            corr = fn(fa_arr, fb_arr)
            matrix.append({
                "factor_a": fa,
                "factor_b": fb,
                "correlation": round(corr, 6),
            })

    return {
        "date": str(date_val),
        "method": method,
        "matrix": matrix,
    }
