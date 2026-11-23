"""因子筛选器 — 基于 IC/ICIR/OLS VIF 筛选有效因子。

筛选维度：
  - ICIR 阈值：ICIR < min_icir → 淘汰
  - VIF 多重共线性：OLS 回归 VIF > max_vif → 剔除冗余
"""



class FactorSelector:
    """因子筛选器。

    输入评估结果 + 因子值，输出筛选后的因子子集。
    所有方法均为 @staticmethod。
    """

    @staticmethod
    def filter_by_icir(
        eval_results: list, min_icir: float = 0.3
    ) -> list[str]:
        """按 ICIR 阈值筛选。"""
        passed: list[str] = []
        for r in eval_results:
            if abs(r.icir) >= min_icir:
                passed.append(r.factor_name)
        return passed

    # ── OLS VIF ──

    @staticmethod
    def _compute_vif(  # noqa: N806 — 数学矩阵命名（X, XtX, Xty）
        factor_values: dict[str, list[float]],
    ) -> dict[str, float]:
        """OLS 回归 VIF = 1 / (1 - R²)。

        factor_values: {factor_name: [截面值, ...]}，所有数组等长
        返回: {factor_name: vif}
        """
        names = sorted(factor_values.keys())
        k = len(names)
        n = len(factor_values[names[0]])
        if k < 2 or n <= k:
            return dict.fromkeys(names, 1.0)

        vif: dict[str, float] = {}
        for i, target in enumerate(names):
            y = factor_values[target]

            # 构建 X: 其余因子的值矩阵 (n × (k-1))，加截距列
            other_names = [n for j, n in enumerate(names) if j != i]
            cols = k  # k-1 个因子 + 1 截距
            X = [[0.0] * cols for _ in range(n)]  # noqa: N806
            for row in range(n):
                X[row][0] = 1.0  # 截距
                for col_idx, oname in enumerate(other_names):
                    X[row][col_idx + 1] = factor_values[oname][row]

            # 正规方程: XᵀX β = Xᵀy
            XtX = [[0.0] * cols for _ in range(cols)]  # noqa: N806
            Xty = [0.0] * cols  # noqa: N806
            for row in range(n):
                for a in range(cols):
                    Xty[a] += X[row][a] * y[row]
                    for b in range(cols):
                        XtX[a][b] += X[row][a] * X[row][b]

            # 高斯消元求解 (XᵀX) β = Xᵀy
            beta = FactorSelector._solve_normal_equations(XtX, Xty, cols)
            if beta is None:
                vif[target] = float("inf")
                continue

            # ŷ = Xβ, 计算 R²
            y_mean = sum(y) / n
            ss_res = 0.0
            ss_tot = 0.0
            for row in range(n):
                y_hat = sum(X[row][c] * beta[c] for c in range(cols))
                ss_res += (y[row] - y_hat) ** 2
                ss_tot += (y[row] - y_mean) ** 2

            r_squared = 1.0 - ss_res / ss_tot if ss_tot > 1e-12 else 0.0
            vif[target] = 1.0 / (1.0 - r_squared) if r_squared < 1.0 - 1e-12 else float("inf")

        return vif

    @staticmethod
    def _solve_normal_equations(
        A: list[list[float]], b: list[float], n: int  # noqa: N803
    ) -> list[float] | None:
        """高斯消元求解 Ax = b。返回 x 或 None（奇异矩阵）。"""
        # 增广矩阵
        M = [A[i][:] + [b[i]] for i in range(n)]  # noqa: N806

        for col in range(n):
            # 部分主元
            pivot_row = max(range(col, n), key=lambda r: abs(M[r][col]))
            if abs(M[pivot_row][col]) < 1e-14:
                return None
            M[col], M[pivot_row] = M[pivot_row], M[col]

            pivot = M[col][col]
            for j in range(col, n + 1):
                M[col][j] /= pivot

            for row in range(n):
                if row != col:
                    factor = M[row][col]
                    for j in range(col, n + 1):
                        M[row][j] -= factor * M[col][j]

        return [M[i][n] for i in range(n)]

    # ── VIF 筛选 ──

    @staticmethod
    def vif_filter(
        client,
        date_val,
        factor_names: list[str],
        max_vif: float = 5.0,
    ) -> list[str]:
        """VIF 多重共线性检验（OLS 回归版）。

        逐因子计算 VIF = 1 / (1 - R²)，剔除 VIF > max_vif 的冗余因子。
        """
        if len(factor_names) < 2:
            return factor_names

        # 拉取截面值
        factor_vals: dict[str, list[float]] = {}
        symbols_union: set[str] = set()
        for name in factor_names:
            df = client.get_factors(date_val, [name])
            if df.is_empty():
                factor_vals[name] = []
                continue
            vals: list[float] = []
            for row in df.iter_rows(named=True):
                fv = row.get("factor_value")
                if fv is not None:
                    vals.append(fv)
                    symbols_union.add(row["symbol"])
            factor_vals[name] = vals

        # 所有因子需要等长截面 → 取最小长度对齐
        min_len = min((len(v) for v in factor_vals.values() if v), default=0)
        if min_len < 10:
            return factor_names

        aligned: dict[str, list[float]] = {}
        for name in factor_names:
            v = factor_vals.get(name, [])
            aligned[name] = v[:min_len] if len(v) >= min_len else [0.0] * min_len

        vif = FactorSelector._compute_vif(aligned)

        return [n for n in factor_names if vif.get(n, float("inf")) <= max_vif]

    # ── ICIR 排名 + 分类分散化推荐 ──

    @staticmethod
    def recommend(
        eval_results: list,
        min_abs_icir: float = 0.15,
        max_per_category: int = 2,
        top_n: int | None = None,
    ) -> dict:
        """基于 ICIR 排名 + 分类分散化的因子推荐。

        适用于小截面样本（N < 因子数 K）导致 VIF 失效的场景。
        筛选规则:
          1. |ICIR| >= min_abs_icir → 通过初筛
          2. 每分类最多选 max_per_category 个（分散化）
          3. 同分类内 |ICIR| 高者优先
          4. 全局按 |ICIR| 降序排列

        Returns:
            {
                "recommended": [{name, category, ic_mean, icir, rank_icir, reason}, ...],
                "excluded": [{name, category, icir, reason}, ...],
                "summary": "N 个因子入选，覆盖 K 个分类"
            }
        """
        passed: list[dict] = []
        excluded: list[dict] = []

        for r in eval_results:
            info = {
                "name": r.factor_name,
                "category": r.category,
                "ic_mean": round(r.ic_mean, 4),
                "icir": round(r.icir, 4),
                "rank_icir": round(r.rank_icir, 4),
            }
            if abs(r.icir) < min_abs_icir:
                info["reason"] = f"|ICIR|={abs(r.icir):.3f} < {min_abs_icir}"
                excluded.append(info)
            else:
                passed.append(info)

        # 按 |ICIR| 降序排列
        passed.sort(key=lambda x: abs(x["icir"]), reverse=True)

        # 分类分散化：每类最多 max_per_category 个
        category_counts: dict[str, int] = {}
        recommended: list[dict] = []
        for info in passed:
            cat = info["category"]
            cnt = category_counts.get(cat, 0)
            if cnt < max_per_category:
                info["reason"] = f"|ICIR|={abs(info['icir']):.3f}，{cat} 类第{cnt+1}名"
                recommended.append(info)
                category_counts[cat] = cnt + 1
            else:
                info["reason"] = f"{cat} 类已满（{max_per_category}个），跳过"
                excluded.append(info)

        if top_n:
            overflow = recommended[top_n:]
            recommended = recommended[:top_n]
            for info in overflow:
                info["reason"] = f"超出 Top-{top_n} 限制"
                excluded.append(info)

        return {
            "recommended": recommended,
            "excluded": excluded,
            "summary": (
                f"{len(recommended)} 个因子入选"
                f"，覆盖 {len(category_counts)} 个分类: "
                + ", ".join(f"{k}({v})" for k, v in sorted(category_counts.items()))
            ),
        }

    # ── 聚合筛选 ──

    @staticmethod
    def select(
        client,
        date_val,
        eval_results: list,
        factor_names: list[str],
        min_icir: float = 0.3,
        max_vif: float = 5.0,
    ) -> dict:
        """一站式筛选：ICIR 过滤 → VIF 检验。

        Returns:
            {
                "icir_passed": [...],
                "icir_failed": [...],
                "vif_passed": [...],
                "vif_removed": [...],
                "selected": [...],
            }
        """
        # ICIR 过滤
        icir_passed = FactorSelector.filter_by_icir(eval_results, min_icir)
        icir_failed = [r.factor_name for r in eval_results
                       if r.factor_name not in icir_passed]

        # VIF 过滤（仅对 ICIR 通过的因子）
        vif_passed = FactorSelector.vif_filter(
            client, date_val,
            [n for n in factor_names if n in icir_passed],
            max_vif,
        )
        vif_removed = [n for n in icir_passed if n not in vif_passed]

        return {
            "icir_passed": icir_passed,
            "icir_failed": icir_failed,
            "vif_passed": vif_passed,
            "vif_removed": vif_removed,
            "selected": vif_passed,
        }
