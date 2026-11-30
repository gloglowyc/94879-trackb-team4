"""
scoring/score_service.py

  GET  /health  -> liveness: the process is up (does NOT mean it can score)
  GET  /ready   -> readiness: model loaded AND a smoke prediction succeeds (200), else 503
  POST /score   -> {"score": float, "spike": bool}
"""
import math
import os
import pickle

import pandas as pd
from flask import Flask, jsonify, request

MODEL_PATH = os.environ.get("MODEL_PATH", "models/artifacts/model.pkl")
FEATURE_COLUMNS = ["midprice_returns", "spread_normalized", "order_book_imbalance", "trade_intensity"]
# Fixed, known-valid input used only to prove the model can actually produce a prediction.
SMOKE_INPUT = {"midprice_returns": 0.0, "spread_normalized": 1e-6, "order_book_imbalance": 0.0, "trade_intensity": 100}

app = Flask(__name__)
_state = {"model": None, "scaler": None, "load_error": None}


def load_model():
    with open(MODEL_PATH, "rb") as f:
        bundle = pickle.load(f)
    _state["model"] = bundle["model"]
    _state["scaler"] = bundle["scaler"]
    print(f"[score_service] loaded model from {MODEL_PATH}")


def _predict(row):
    x = pd.DataFrame([{c: row[c] for c in FEATURE_COLUMNS}])
    return float(_state["model"].predict_proba(_state["scaler"].transform(x))[0, 1])


@app.route("/health", methods=["GET"])
def health():
    # Liveness only: kept unchanged for compatibility.
    return jsonify({"status": "ok", "model_loaded": _state["model"] is not None})


@app.route("/ready", methods=["GET"])
def ready():
    # Readiness: should this instance receive scoring traffic?
    if _state["model"] is None:
        return jsonify({"ready": False, "reason": f"model not loaded from {MODEL_PATH}",
                        "load_error": _state["load_error"]}), 503
    try:
        prob = _predict(SMOKE_INPUT)
    except Exception as e:
        return jsonify({"ready": False, "reason": f"smoke prediction failed: {e}"}), 503
    if math.isnan(prob) or not (0.0 <= prob <= 1.0):
        return jsonify({"ready": False, "reason": f"invalid smoke score {prob}"}), 503
    return jsonify({"ready": True, "model_path": MODEL_PATH, "smoke_score": prob}), 200


@app.route("/score", methods=["POST"])
def score():
    if _state["model"] is None:
        return jsonify({"error": "model not loaded"}), 503
    payload = request.get_json(force=True)
    missing = [c for c in FEATURE_COLUMNS if c not in payload]
    if missing:
        return jsonify({"error": f"missing fields: {missing}"}), 400
    prob = _predict(payload)
    return jsonify({"score": prob, "spike": prob >= 0.5})


if __name__ == "__main__":
    try:
        load_model()
    except FileNotFoundError as e:
        _state["load_error"] = str(e)
        print(f"[score_service] ERROR: no model found at {MODEL_PATH}. "
              f"Service is live but NOT ready; /ready will return 503.")
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8000)))
