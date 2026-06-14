import logging
import os
from pathlib import Path

import pandas as pd
from catboost import CatBoostClassifier


logger = logging.getLogger(__name__)

os.environ["CUDA_VISIBLE_DEVICES"] = "-1"

MODEL_PATH = Path(__file__).resolve().parents[1] / "models" / "my_catboost.cbm"
THRESHOLD = float(os.getenv("FRAUD_THRESHOLD", "0.5"))

model = CatBoostClassifier()
model.load_model(str(MODEL_PATH))
logger.info("Loaded model from %s", MODEL_PATH)


def make_pred(dt, source_info="kafka"):
    y_proba = model.predict_proba(dt)[:, 1]
    prediction = pd.DataFrame({
        "score": y_proba,
        "fraud_flag": (y_proba > THRESHOLD).astype(int),
    })
    logger.info("Prediction complete for %s", source_info)
    return prediction, y_proba
