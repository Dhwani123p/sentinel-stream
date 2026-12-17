"""Week-1 training: time-based split, baselines, LightGBM, ablation, ONNX export.

    python -m training.train --features data/features.parquet --out artifacts

Writes artifacts/champion/{model.onnx,meta.json}, artifacts/thresholds.json and
artifacts/report.json. Logs to MLflow when MLFLOW_TRACKING_URI is set.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any


def recall_at_fpr(y: Any, s: Any, fpr_target: float = 0.01) -> float:
    from sklearn.metrics import roc_curve

    fpr, tpr, _ = roc_curve(y, s)
    ok = fpr <= fpr_target
    return float(tpr[ok].max()) if ok.any() else 0.0


def evaluate(y: Any, s: Any) -> dict[str, float]:
    from sklearn.metrics import average_precision_score, roc_auc_score

    return {
        "pr_auc": float(average_precision_score(y, s)),
        "roc_auc": float(roc_auc_score(y, s)),
        "recall_at_1pct_fpr": recall_at_fpr(y, s),
    }


def time_split(df: Any) -> tuple[Any, Any, Any]:
    t = df["event_time"]
    t70, t85 = t.quantile(0.70), t.quantile(0.85)
    return df[t < t70], df[(t >= t70) & (t < t85)], df[t >= t85]


def fit_lgbm(X: Any, y: Any, Xv: Any, yv: Any, seed: int = 42) -> Any:
    import lightgbm as lgb

    pos = max(1, int(y.sum()))
    model = lgb.LGBMClassifier(
        n_estimators=2000, learning_rate=0.05, num_leaves=63, min_child_samples=50,
        subsample=0.8, subsample_freq=1, colsample_bytree=0.8,
        scale_pos_weight=(len(y) - pos) / pos, random_state=seed, verbose=-1,
    )
    model.fit(X, y, eval_set=[(Xv, yv)], eval_metric="average_precision",
              callbacks=[lgb.early_stopping(100, verbose=False)])
    return model


def pick_thresholds(yv: Any, sv: Any, review_min_precision: float = 0.5,
                    block_min_precision: float = 0.9,
                    max_review_rate: float = 0.02) -> dict[str, float]:
    """Thresholds from the validation PR curve.

    t_review: lowest score whose flagged set (REVIEW+BLOCK) has precision >=
      review_min_precision, raised if needed so flagged volume stays <=
      max_review_rate of traffic (spec §9: the 2% is a cap, not a target).
    t_block: lowest score with precision >= block_min_precision, never below t_review.
    """
    import numpy as np
    from sklearn.metrics import precision_recall_curve

    sv = np.asarray(sv)
    prec, _, thr = precision_recall_curve(yv, sv)

    def lowest_with_precision(p: float) -> float | None:
        ok = np.where(prec[:-1] >= p)[0]
        return float(thr[ok[0]]) if len(ok) else None

    cap = float(np.quantile(sv, 1 - max_review_rate))
    t_review = max(lowest_with_precision(review_min_precision) or cap, cap)
    t_block = lowest_with_precision(block_min_precision)
    if t_block is None:
        t_block = float(np.quantile(sv, 0.999))
    return {"t_review": t_review, "t_block": max(t_block, t_review)}


def threshold_report(y: Any, s: Any, th: dict[str, float]) -> dict[str, float]:
    """Operating point on a held-out set: traffic share and quality per action."""
    import numpy as np

    y, s = np.asarray(y), np.asarray(s)
    flagged, blocked = s >= th["t_review"], s >= th["t_block"]
    n_pos = max(1, int(y.sum()))
    return {
        "flagged_rate": float(flagged.mean()),
        "block_rate": float(blocked.mean()),
        "flagged_precision": float(y[flagged].mean()) if flagged.any() else 0.0,
        "flagged_recall": float(y[flagged].sum() / n_pos),
        "block_precision": float(y[blocked].mean()) if blocked.any() else 0.0,
        "block_recall": float(y[blocked].sum() / n_pos),
    }


def onnx_parity(model_dir: Path, X: Any, ref_scores: Any,
                th: dict[str, float]) -> dict[str, float]:
    """Score X through the scorer's own ONNX loader and compare with LightGBM."""
    import numpy as np

    from scorer.core import Policy
    from scorer.model import OnnxModel

    onnx_scores = np.asarray(OnnxModel(model_dir).predict(X.values.tolist()))
    ref = np.asarray(ref_scores)
    diff = np.abs(onnx_scores - ref)
    pol = Policy(th["t_review"], th["t_block"])
    actions_differ = sum(pol.action(a) != pol.action(b) for a, b in zip(onnx_scores, ref,
                                                                         strict=True))
    return {
        "rows": int(len(ref)),
        "max_abs_diff": float(diff.max()),
        "p99_abs_diff": float(np.quantile(diff, 0.99)),
        "rows_diff_gt_1e-4": int((diff > 1e-4).sum()),
        "action_mismatches": int(actions_differ),
    }


def export_onnx(model: Any, n_features: int, path: Path) -> None:
    import onnxmltools
    from onnxmltools.convert.common.data_types import FloatTensorType

    onx = onnxmltools.convert_lightgbm(
        model.booster_, initial_types=[("input", FloatTensorType([None, n_features]))],
        zipmap=False, target_opset=15,
    )
    path.write_bytes(onx.SerializeToString())


def main(argv: list[str] | None = None) -> None:
    import numpy as np
    import pandas as pd
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    from featurelib.config import load_feature_config
    from scorer.rules import SEVERITY, RulesEngine

    ap = argparse.ArgumentParser()
    ap.add_argument("--features", type=Path, default=Path("data/features.parquet"))
    ap.add_argument("--out", type=Path, default=Path("artifacts"))
    args = ap.parse_args(argv)

    cfg = load_feature_config()
    names, stateless = cfg.names, cfg.names_in_group("stateless")
    df = pd.read_parquet(args.features)
    tr, va, te = time_split(df)
    y_tr, y_va, y_te = tr.is_fraud.values, va.is_fraud.values, te.is_fraud.values
    report: dict[str, Any] = {"rows": {"train": len(tr), "val": len(va), "test": len(te)},
                              "fraud_rate": {"train": float(y_tr.mean()),
                                             "test": float(y_te.mean())}}

    # (a) rules only: severity as a 0/0.5/1 score
    rules = RulesEngine.from_yaml()
    rule_scores = np.array([SEVERITY[rules.evaluate(r)[1]] / 2
                            for r in te[names].to_dict("records")])
    report["rules_only"] = evaluate(y_te, rule_scores)

    # (b) logistic regression
    lr = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                       LogisticRegression(max_iter=2000, class_weight="balanced"))
    lr.fit(tr[names].values, y_tr)
    report["logistic_regression"] = evaluate(y_te, lr.predict_proba(te[names].values)[:, 1])

    # (c) LightGBM, all features + ablation on stateless features only
    t0 = time.time()
    full = fit_lgbm(tr[names], y_tr, va[names], y_va)
    s_te = full.predict_proba(te[names])[:, 1]
    report["lightgbm"] = evaluate(y_te, s_te)
    report["lightgbm"]["train_secs"] = round(time.time() - t0, 1)
    base = fit_lgbm(tr[stateless], y_tr, va[stateless], y_va)
    report["ablation_stateless_lightgbm"] = evaluate(y_te, base.predict_proba(te[stateless])[:, 1])

    thresholds = pick_thresholds(y_va, full.predict_proba(va[names])[:, 1])
    report["thresholds"] = thresholds
    report["operating_point_test"] = threshold_report(y_te, s_te, thresholds)
    report["feature_importance"] = dict(sorted(
        zip(names, map(int, full.booster_.feature_importance("gain")), strict=True),
        key=lambda kv: -kv[1]))

    version = time.strftime("%Y%m%d-%H%M%S")
    out = args.out / "champion"
    out.mkdir(parents=True, exist_ok=True)
    export_onnx(full, len(names), out / "model.onnx")
    (out / "meta.json").write_text(json.dumps({"version": version, "feature_names": names}))
    parity = onnx_parity(out, te[names], s_te, thresholds)
    report["onnx_parity_test"] = parity
    if parity["action_mismatches"] > 0.001 * parity["rows"]:
        raise SystemExit(f"ONNX export disagrees with LightGBM: {parity}")
    (args.out / "thresholds.json").write_text(json.dumps(thresholds, indent=2))
    (args.out / "report.json").write_text(json.dumps(report, indent=2))

    if os.environ.get("MLFLOW_TRACKING_URI"):
        import mlflow

        mlflow.set_experiment("sentinel-fraud")
        with mlflow.start_run(run_name=f"lgbm-{version}"):
            mlflow.log_params(full.get_params())
            for k, v in report["lightgbm"].items():
                mlflow.log_metric(k, v)
            mlflow.log_metric("ablation_pr_auc", report["ablation_stateless_lightgbm"]["pr_auc"])
            mlflow.log_artifacts(str(out))
            mlflow.log_artifact(str(args.out / "report.json"))

    print(json.dumps({k: v for k, v in report.items() if k != "feature_importance"}, indent=2))


if __name__ == "__main__":
    main()
