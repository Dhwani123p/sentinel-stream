"""Model wrappers. ONNX Runtime for real models; NullModel until one is trained."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Protocol


class Model(Protocol):
    version: str
    feature_names: list[str]

    def predict(self, rows: list[list[float]]) -> list[float]: ...


class NullModel:
    """Scores everything 0 so only rules act. Used before week-1 training lands."""

    version = "none"

    def __init__(self, feature_names: list[str]) -> None:
        self.feature_names = feature_names

    def predict(self, rows: list[list[float]]) -> list[float]:
        return [0.0] * len(rows)


class OnnxModel:
    """Expects artifacts/<name>/model.onnx plus meta.json with
    {"version": ..., "feature_names": [...]} written by training/train.py."""

    def __init__(self, model_dir: str | Path) -> None:
        import numpy as np
        import onnxruntime as ort

        d = Path(model_dir)
        meta = json.loads((d / "meta.json").read_text())
        self.version = str(meta["version"])
        self.feature_names = list(meta["feature_names"])
        opts = ort.SessionOptions()
        opts.intra_op_num_threads = int(os.environ.get("ORT_THREADS", "1"))
        self.sess = ort.InferenceSession(str(d / "model.onnx"), opts,
                                         providers=["CPUExecutionProvider"])
        self.input_name = self.sess.get_inputs()[0].name
        self._np = np
        # Classifier exports emit [label, probabilities]; regressors a single tensor.
        outs = [o.name for o in self.sess.get_outputs()]
        self.prob_output = next((o for o in outs if "prob" in o.lower()), outs[-1])

    def predict(self, rows: list[list[float]]) -> list[float]:
        if not rows:
            return []
        x = self._np.asarray(rows, dtype=self._np.float32)
        (probs,) = self.sess.run([self.prob_output], {self.input_name: x})
        if isinstance(probs, list):  # zipmap output: list of {class: prob}
            return [float(p[1]) for p in probs]
        probs = self._np.asarray(probs)
        return [float(v) for v in (probs[:, 1] if probs.ndim == 2 else probs)]


def load_model(model_dir: str | None, default_features: list[str]) -> Model:
    if model_dir and (Path(model_dir) / "model.onnx").exists():
        return OnnxModel(model_dir)
    return NullModel(default_features)
