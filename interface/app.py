import json
import os
import time
import uuid
from datetime import date, datetime

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import psycopg2
import streamlit as st
from kafka import KafkaProducer


KAFKA_CONFIG = {
    "bootstrap_servers": os.getenv("KAFKA_BROKERS", "kafka:9092"),
    "topic": os.getenv("KAFKA_TOPIC", "transactions"),
}


def load_file(uploaded_file):
    try:
        return pd.read_csv(uploaded_file)
    except Exception as exc:
        st.error(f"Не удалось прочитать CSV: {exc}")
        return None


def to_json_value(value):
    if value is None or pd.isna(value):
        return None
    if isinstance(value, np.integer):
        return int(value)
    if isinstance(value, np.floating):
        return float(value)
    if isinstance(value, (datetime, date, pd.Timestamp)):
        return value.isoformat()
    return value


def row_to_payload(row):
    return {key: to_json_value(value) for key, value in row.items()}


def build_transaction(row):
    data = row_to_payload(row)
    transaction_id = data.pop("transaction_id", None) or str(uuid.uuid4())
    return {
        "transaction_id": str(transaction_id),
        "data": data,
    }


def send_to_kafka(df, topic, bootstrap_servers):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        security_protocol="PLAINTEXT",
        retries=5,
    )

    progress_bar = st.progress(0)
    total_rows = len(df)

    try:
        for position, (_, row) in enumerate(df.iterrows(), start=1):
            producer.send(topic, value=build_transaction(row))
            progress_bar.progress(position / total_rows)
            time.sleep(0.01)
        producer.flush()
        return True
    except Exception as exc:
        st.error(f"Не удалось отправить данные в Kafka: {exc}")
        return False
    finally:
        producer.close()


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv("POSTGRES_DB", "fraud_db"),
        user=os.getenv("POSTGRES_USER", "fraud_user"),
        password=os.getenv("POSTGRES_PASSWORD", "fraud_pass"),
    )


def read_sql(query, params=None):
    with get_db_connection() as conn:
        return pd.read_sql(query, conn, params=params)


def load_fraud_transactions(limit=10):
    return read_sql("""
        SELECT transaction_id, score, fraud_flag, us_state, merch, cat_id, created_at
        FROM scores
        WHERE fraud_flag = 1
        ORDER BY created_at DESC
        LIMIT %s;
    """, (limit,))


def load_scores(limit=100):
    return read_sql("""
        SELECT score
        FROM scores
        ORDER BY created_at DESC
        LIMIT %s;
    """, (limit,))


st.set_page_config(page_title="Fraud scoring", layout="wide")
st.title("Fraud scoring")

if "uploaded_files" not in st.session_state:
    st.session_state.uploaded_files = {}

upload_tab, results_tab = st.tabs(["Поток транзакций", "Результаты"])

with upload_tab:
    uploaded_file = st.file_uploader("CSV с транзакциями", type=["csv"])

    if uploaded_file and uploaded_file.name not in st.session_state.uploaded_files:
        st.session_state.uploaded_files[uploaded_file.name] = {
            "status": "загружен",
            "df": load_file(uploaded_file),
        }

    if not st.session_state.uploaded_files:
        st.info("Загрузите test.csv и отправьте строки в Kafka.")

    for file_name, file_data in st.session_state.uploaded_files.items():
        left, middle, right = st.columns([4, 2, 2])

        with left:
            st.write(file_name)
            st.caption(f"Статус: {file_data['status']}")

        with middle:
            if file_data["df"] is not None:
                st.metric("Строк", len(file_data["df"]))

        with right:
            if st.button("Отправить", key=f"send_{file_name}"):
                if file_data["df"] is None or file_data["df"].empty:
                    st.error("В файле нет строк для отправки.")
                else:
                    with st.spinner("Отправка в Kafka"):
                        if send_to_kafka(
                            file_data["df"],
                            KAFKA_CONFIG["topic"],
                            KAFKA_CONFIG["bootstrap_servers"],
                        ):
                            st.session_state.uploaded_files[file_name]["status"] = "отправлен"
                            st.rerun()

with results_tab:
    if st.button("Посмотреть результаты"):
        fraud_df = load_fraud_transactions(limit=10)
        score_df = load_scores(limit=100)

        st.subheader('Последние транзакции с fraud_flag == 1')
        if fraud_df.empty:
            st.write("Таких записей пока нет.")
        else:
            st.dataframe(fraud_df, use_container_width=True)

        st.subheader("Распределение скоров последних транзакций")
        if score_df.empty:
            st.write("В базе пока нет записей.")
        else:
            fig, ax = plt.subplots(figsize=(9, 4))
            ax.hist(score_df["score"], bins=30, color="#2f80ed", edgecolor="white")
            ax.set_xlabel("score")
            ax.set_ylabel("count")
            ax.grid(axis="y", linestyle=":", alpha=0.5)
            st.pyplot(fig)
