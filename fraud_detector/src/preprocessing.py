import logging

import numpy as np
import pandas as pd


logger = logging.getLogger(__name__)


def haversine(lat1, lon1, lat2, lon2):
    radius = 6371
    lat1, lon1, lat2, lon2 = map(np.radians, [lat1, lon1, lat2, lon2])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = np.sin(dlat / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2) ** 2
    c = 2 * np.arctan2(np.sqrt(a), np.sqrt(1 - a))
    return radius * c


def add_features(df):
    df_ = df.copy()

    for column in ["lat", "lon", "merchant_lat", "merchant_lon"]:
        if column in df_.columns:
            df_[column] = pd.to_numeric(df_[column], errors="coerce")

    df_["haversine"] = haversine(
        df_["lat"],
        df_["lon"],
        df_["merchant_lat"],
        df_["merchant_lon"],
    )

    transaction_time = pd.to_datetime(df_["transaction_time"], errors="coerce")
    df_["year"] = transaction_time.dt.year.fillna(0).astype("int16")
    df_["month"] = transaction_time.dt.month.fillna(0).astype("int8")
    df_["day"] = transaction_time.dt.day.fillna(0).astype("int8")
    df_["hour"] = transaction_time.dt.hour.fillna(0).astype("int8")
    df_["minute"] = transaction_time.dt.minute.fillna(0).astype("int8")
    df_["weekend"] = (transaction_time.dt.dayofweek > 4).fillna(False).astype("int8")

    drop_columns = ["transaction_time", "name_1", "name_2", "street"]
    return df_.drop(columns=[column for column in drop_columns if column in df_.columns])


def run_preproc(input_df):
    output_df = add_features(input_df)
    logger.info("Preprocessed message. Shape: %s", output_df.shape)
    return output_df
