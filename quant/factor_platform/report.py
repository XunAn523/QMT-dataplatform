"""因子评估报告生成。

生成单因子评估报告（HTML/Markdown），包含：
  - 因子基本信息
  - IC 统计表
  - IC 衰减表
  - 分层回测表
  - 分层净值曲线数据（Phase 2 图表化）
"""

from datetime import date


def generate_report(
    evaluator,
    factor_name: str,
    output_path: str,
    symbols: list[str] | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    fmt: str = "html",
) -> None:
    """生成单因子评估报告。"""
    result = evaluator.evaluate(
        factor_name=factor_name,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
    )

    if fmt == "html":
        _write_html(result, output_path)
    elif fmt == "md":
        _write_markdown(result, output_path)
    else:
        raise ValueError(f"不支持的格式: {fmt}，支持 html / md")


# ── Markdown ──

def _write_markdown(result, path: str) -> None:
    lines = [
        f"# 因子评估报告: {result.factor_name}",
        "",
        "## 基本信息",
        "",
        "| 属性 | 值 |",
        "|------|-----|",
        f"| 因子名 | {result.factor_name} |",
        f"| 分类 | {result.category} |",
        f"| 评估区间 | {result.start_date} ~ {result.end_date} |",
        "",
        "## IC 统计",
        "",
        "| 指标 | 值 |",
        "|------|-----|",
        f"| IC 均值 | {result.ic_mean:.4f} |",
        f"| IC 标准差 | {result.ic_std:.4f} |",
        f"| ICIR | {result.icir:.3f} |",
        f"| Rank IC 均值 | {result.rank_ic_mean:.4f} |",
        f"| Rank ICIR | {result.rank_icir:.3f} |",
        f"| IC 正值比例 | {result.ic_positive_ratio:.2%} |",
        "",
        "## 分层回测",
        "",
        "| 指标 | 值 |",
        "|------|-----|",
        f"| 多头年化收益 | {result.long_ann_return:.2%} |",
        f"| 空头年化收益 | {result.short_ann_return:.2%} |",
        f"| 多空年化收益 | {result.spread_ann_return:.2%} |",
        f"| 多空最大回撤 | {result.max_drawdown:.2%} |",
        "",
    ]

    if result.decay_series:
        lines += [
            "## IC 衰减",
            "",
            "| Lag | IC 均值 | ICIR | 有效天数 |",
            "|-----|---------|------|----------|",
        ]
        for d in result.decay_series:
            lines.append(
                f"| {d['lag']} | {d['ic_mean']:.4f} | {d['icir']:.3f} | {d['n_days']} |"
            )
        lines.append("")

    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))


# ── HTML ──

def _write_html(result, path: str) -> None:
    parts = [
        "<!DOCTYPE html>",
        '<html lang="zh-CN">',
        "<head>",
        '<meta charset="UTF-8">',
        f"<title>因子评估: {result.factor_name}</title>",
        "<style>",
        "  body { font-family: -apple-system, sans-serif; max-width: 800px; margin: 2rem auto; }",
        "  table { border-collapse: collapse; width: 100%; margin: 1rem 0; }",
        "  th, td { border: 1px solid #ddd; padding: 8px; text-align: right; }",
        "  th { background: #f5f5f5; }",
        "  h2 { border-bottom: 2px solid #333; padding-bottom: 0.5rem; }",
        "</style>",
        "</head>",
        "<body>",
        f"<h1>因子评估报告: {result.factor_name}</h1>",
        "<h2>基本信息</h2>",
        "<table>",
        "  <tr><th>属性</th><th>值</th></tr>",
        f"  <tr><td>因子名</td><td>{result.factor_name}</td></tr>",
        f"  <tr><td>分类</td><td>{result.category}</td></tr>",
        f"  <tr><td>评估区间</td><td>{result.start_date} ~ {result.end_date}</td></tr>",
        "</table>",
        "<h2>IC 统计</h2>",
        "<table>",
        "  <tr><th>指标</th><th>值</th></tr>",
        f"  <tr><td>IC 均值</td><td>{result.ic_mean:.4f}</td></tr>",
        f"  <tr><td>IC 标准差</td><td>{result.ic_std:.4f}</td></tr>",
        f"  <tr><td>ICIR</td><td>{result.icir:.3f}</td></tr>",
        f"  <tr><td>Rank IC 均值</td><td>{result.rank_ic_mean:.4f}</td></tr>",
        f"  <tr><td>Rank ICIR</td><td>{result.rank_icir:.3f}</td></tr>",
        f"  <tr><td>IC 正值比例</td><td>{result.ic_positive_ratio:.2%}</td></tr>",
        "</table>",
        "<h2>分层回测</h2>",
        "<table>",
        "  <tr><th>指标</th><th>值</th></tr>",
        f"  <tr><td>多头年化收益</td><td>{result.long_ann_return:.2%}</td></tr>",
        f"  <tr><td>空头年化收益</td><td>{result.short_ann_return:.2%}</td></tr>",
        f"  <tr><td>多空年化收益</td><td>{result.spread_ann_return:.2%}</td></tr>",
        f"  <tr><td>多空最大回撤</td><td>{result.max_drawdown:.2%}</td></tr>",
        "</table>",
    ]

    if result.decay_series:
        parts += [
            "<h2>IC 衰减</h2>",
            "<table>",
            "  <tr><th>Lag</th><th>IC 均值</th><th>ICIR</th><th>有效天数</th></tr>",
        ]
        for d in result.decay_series:
            parts.append(
                f"  <tr><td>{d['lag']}</td><td>{d['ic_mean']:.4f}</td>"
                f"<td>{d['icir']:.3f}</td><td>{d['n_days']}</td></tr>"
            )
        parts.append("</table>")

    parts += ["</body>", "</html>"]

    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(parts))
