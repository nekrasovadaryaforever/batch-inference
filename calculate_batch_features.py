import pandas as pd
import numpy as np
import logging
from typing import Optional, Dict, Any
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)


def load_source_tables(
    conn_id: str,
    run_date: pd.Timestamp,
    window_days_7: int = 7,
    window_days_30: int = 30,
) -> Dict[str, pd.DataFrame]:
    """
    Загружает исходные таблицы через PostgresHook.
    
    :param conn_id: ID соединения в Airflow (например, 'ecommerce_db')
    :param run_date: Дата расчёта (правая граница окна)
    :return: Словарь DataFrames: {'events', 'sessions', 'orders', 'customers'}
    """
    start_30d = run_date - pd.Timedelta(days=window_days_30)

    # Получаем соединение через Airflow Hook. 

    hook = PostgresHook(postgres_conn_id=conn_id)
    
    # Важно: используем контекстный менеджер, чтобы соединение гарантированно закрылось
    with hook.get_conn() as conn:
        log.info("Loading events...")
        events = pd.read_sql(
            """
            SELECT event_id, session_id, product_id, event_type, timestamp
            FROM events
            WHERE timestamp >= %(start_30)s AND timestamp < %(run_date)s
            """,
            con=conn,
            params={"start_30": start_30d, "run_date": run_date},
        )
        log.info(f"Loaded events: {len(events)} rows")

        log.info("Loading sessions...")
        sessions = pd.read_sql(
            """
            SELECT session_id, customer_id, start_time
            FROM sessions
            WHERE start_time >= %(start_30)s AND start_time < %(run_date)s
            """,
            con=conn,
            params={"start_30": start_30d, "run_date": run_date},
        )
        log.info(f"Loaded sessions: {len(sessions)} rows")

        log.info("Loading orders...")
        orders = pd.read_sql(
            """
            SELECT customer_id, order_time, total_usd
            FROM orders
            WHERE order_time >= %(start_30)s AND order_time < %(run_date)s
            """,
            con=conn,
            params={"start_30": start_30d, "run_date": run_date},
        )
        log.info(f"Loaded orders: {len(orders)} rows")

        log.info("Loading customers...")
        # Для customers параметры не нужны
        customers = pd.read_sql(
            "SELECT customer_id, signup_date FROM customers",
            con=conn,
        )
        log.info(f"Loaded customers: {len(customers)} rows")

    # --- Приведение типов и очистка ---
    for df, col in [
        (events, "timestamp"),
        (sessions, "start_time"),
        (orders, "order_time"),
        (customers, "signup_date"),
    ]:
        df[col] = pd.to_datetime(df[col], utc=True, errors="coerce")

    events = events.dropna(subset=["timestamp"])
    sessions = sessions.dropna(subset=["start_time"])
    orders = orders.dropna(subset=["order_time"])
    customers = customers.dropna(subset=["signup_date"])

    events = events.drop_duplicates(subset=["event_id"], keep="first")

    return {
        "events": events,
        "sessions": sessions,
        "orders": orders,
        "customers": customers,
    }


def add_event_window_features(
    events: pd.DataFrame,
    sessions: pd.DataFrame,
    run_date: pd.Timestamp,
    window_7d: pd.Timedelta,
    window_30d: pd.Timedelta,
) -> pd.DataFrame:
    """
    Считает признаки по событиям: page_view, add_to_cart, purchase,
    уникальные товары за 7 и 30 дней.
    Возвращает DataFrame с customer_id и признаками.
    """
    # Добавляем customer_id
    events_with_cust = events.merge(
        sessions[["session_id", "customer_id"]], on="session_id", how="left"
    )
    events_prod = events[events["product_id"].notna()].copy()
    events_prod_with_cust = events_prod.merge(
        sessions[["session_id", "customer_id"]], on="session_id", how="left"
    )

    # Окна
    ev_7d = events_with_cust[
        (events_with_cust["timestamp"] >= run_date - window_7d)
        & (events_with_cust["timestamp"] < run_date)
    ]
    ev_30d = events_with_cust[
        (events_with_cust["timestamp"] >= run_date - window_30d)
        & (events_with_cust["timestamp"] < run_date)
    ]

    ev_prod_7d = events_prod_with_cust[
        (events_prod_with_cust["timestamp"] >= run_date - window_7d)
        & (events_prod_with_cust["timestamp"] < run_date)
    ]
    ev_prod_30d = events_prod_with_cust[
        (events_prod_with_cust["timestamp"] >= run_date - window_30d)
        & (events_prod_with_cust["timestamp"] < run_date)
    ]

    # Агрегации 7 дней
    ev7 = (
        ev_7d.groupby("customer_id")
        .agg(
            page_views_7d=("event_type", lambda x: (x == "page_view").sum()),
            add_to_cart_7d=("event_type", lambda x: (x == "add_to_cart").sum()),
            purchase_7d=("event_type", lambda x: (x == "purchase").sum()),
        )
        .reset_index()
    )

    prod7 = (
        ev_prod_7d.groupby("customer_id")
        .agg(unique_products_7d=("product_id", "nunique"))
        .reset_index()
    )

    # Агрегации 30 дней
    ev30 = (
        ev_30d.groupby("customer_id")
        .agg(
            page_views_30d=("event_type", lambda x: (x == "page_view").sum()),
            add_to_cart_30d=("event_type", lambda x: (x == "add_to_cart").sum()),
            purchase_30d=("event_type", lambda x: (x == "purchase").sum()),
        )
        .reset_index()
    )

    prod30 = (
        ev_prod_30d.groupby("customer_id")
        .agg(unique_products_30d=("product_id", "nunique"))
        .reset_index()
    )

    df = ev7.merge(prod7, on="customer_id", how="outer") \
             .merge(ev30, on="customer_id", how="outer") \
             .merge(prod30, on="customer_id", how="outer")

    return df


def add_session_features(
    sessions: pd.DataFrame,
    run_date: pd.Timestamp,
    window_7d: pd.Timedelta,
    window_30d: pd.Timedelta,
) -> pd.DataFrame:
    """
    Считает количество сессий и среднюю длительность за 7 и 30 дней.
    Так как end_time может отсутствовать, длительность сессии = 0.
    """
    sess_7d = sessions[
        (sessions["start_time"] >= run_date - window_7d)
        & (sessions["start_time"] < run_date)
    ].copy()
    sess_30d = sessions[
        (sessions["start_time"] >= run_date - window_30d)
        & (sessions["start_time"] < run_date)
    ].copy()

    sess_7d["session_duration_sec"] = 0.0
    sess_30d["session_duration_sec"] = 0.0

    sess7 = (
        sess_7d.groupby("customer_id")
        .agg(sessions_count_7d=("session_id", "count"))
        .reset_index()
    )

    sess30 = (
        sess_30d.groupby("customer_id")
        .agg(
            sessions_count_30d=("session_id", "count"),
            avg_session_length_30d=("session_duration_sec", "mean"),
        )
        .reset_index()
    )
    sess30["avg_session_length_30d"] = sess30["avg_session_length_30d"].fillna(0.0)

    df = sess7.merge(sess30, on="customer_id", how="outer")
    return df


def add_order_features(
    orders: pd.DataFrame,
    run_date: pd.Timestamp,
    window_30d: pd.Timedelta,
) -> pd.DataFrame:
    """
    Считает заказы и выручку за 30 дней, а также days_since_last_purchase.
    """
    ord_30d = orders[
        (orders["order_time"] >= run_date - window_30d)
        & (orders["order_time"] < run_date)
    ].copy()
    ord_30d["total_usd"] = pd.to_numeric(ord_30d["total_usd"], errors="coerce").fillna(
        0.0
    )

    ord_agg = (
        ord_30d.groupby("customer_id")
        .agg(
            orders_count_30d=("order_time", "count"),
            revenue_30d=("total_usd", "sum"),
            avg_order_value_30d=("total_usd", "mean"),
            last_order_time=("order_time", "max"),
        )
        .reset_index()
    )

    ord_agg["revenue_30d"] = ord_agg["revenue_30d"].fillna(0.0)
    ord_agg["avg_order_value_30d"] = ord_agg["avg_order_value_30d"].fillna(0.0)

    ord_agg["days_since_last_purchase"] = (
        (run_date - ord_agg["last_order_time"]).dt.days
    ).fillna(-1)

    return ord_agg[[
        "customer_id",
        "orders_count_30d",
        "revenue_30d",
        "avg_order_value_30d",
        "days_since_last_purchase",
    ]]


def add_conversion_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Считает конверсии на основе уже имеющихся счётчиков.
    Конверсии: view->cart и cart->purchase за 7 и 30 дней.
    Защита от деления на ноль.
    """
    cols = [
        ("add_to_cart_7d", "page_views_7d", "conv_view_to_cart_7d"),
        ("purchase_7d", "add_to_cart_7d", "conv_cart_to_purchase_7d"),
        ("add_to_cart_30d", "page_views_30d", "conv_view_to_cart_30d"),
        ("purchase_30d", "add_to_cart_30d", "conv_cart_to_purchase_30d"),
    ]

    for num, denom, new_col in cols:
        df[new_col] = (
            df[num] / df[denom].replace(0, np.nan)
        ).fillna(0.0)

    return df


def build_batch_features(
    data: Dict[str, pd.DataFrame],
    run_date: pd.Timestamp,
) -> pd.DataFrame:
    """
    Собирает итоговую таблицу признаков: одна строка на (customer_id, run_date).
    Применяет все функции и заполняет пропуски по правилам.
    """
    events = data["events"]
    sessions = data["sessions"]
    orders = data["orders"]
    customers = data["customers"]

    window_7d = pd.Timedelta(days=7)
    window_30d = pd.Timedelta(days=30)

    # Признаки по событиям
    feat_events = add_event_window_features(
        events, sessions, run_date, window_7d, window_30d
    )

    # Признаки по сессиям
    feat_sessions = add_session_features(
        sessions, run_date, window_7d, window_30d
    )

    # Признаки по заказам
    feat_orders = add_order_features(orders, run_date, window_30d)

    # Базовый DF: клиенты + возраст
    customers["customer_age_years"] = (
        ((run_date - customers["signup_date"]).dt.days / 365.25).fillna(0)
    )
    base = customers[["customer_id", "signup_date", "customer_age_years"]].copy()

    # Склеиваем все части
    features = (
        base.merge(feat_events, on="customer_id", how="left")
        .merge(feat_sessions, on="customer_id", how="left")
        .merge(feat_orders, on="customer_id", how="left")
    )

    # Конверсионные признаки
    features = add_conversion_features(features)

    # Заполнение пропусков
    count_cols = [
        c for c in features.columns
        if c.endswith("_count_")
        or c.startswith(("page_views", "add_to_cart", "purchase", "unique_products"))
    ]
    float_cols = [
        c
        for c in features.columns
        if c
        not in count_cols + ["customer_id", "signup_date", "customer_age_years", "days_since_last_purchase"]
    ]

    features[count_cols] = features[count_cols].fillna(0).astype(int)
    features[float_cols] = features[float_cols].fillna(0.0)
    features["days_since_last_purchase"] = features["days_since_last_purchase"].fillna(-1).astype(int)

    features["run_date"] = run_date

    # Порядок колонок
    cols_order = [
        "customer_id",
        "run_date",
        "signup_date",
        "customer_age_years",
        # 7 дней
        "page_views_7d",
        "add_to_cart_7d",
        "conv_view_to_cart_7d",
        "conv_cart_to_purchase_7d",
        "unique_products_7d",
        "sessions_count_7d",
        # 30 дней
        "page_views_30d",
        "add_to_cart_30d",
        "conv_view_to_cart_30d",
        "conv_cart_to_purchase_30d",
        "unique_products_30d",
        "sessions_count_30d",
        "avg_session_length_30d",
        # Заказы
        "orders_count_30d",
        "revenue_30d",
        "avg_order_value_30d",
        "days_since_last_purchase",
    ]
    features = features[cols_order]

    return features


def save_features(
    features: pd.DataFrame,
    conn_str: str,
    table_name: str = "batch_features",
    mode: str = "append",  # 'replace' | 'append'
    save_csv_path: Optional[str] = None,
) -> None:
    """
    Сохраняет таблицу признаков в PostgreSQL и/или в CSV.
    mode='replace' — полная перезапись таблицы (mode='replace' — полная перезапись таблицы (удобно для отладки и единичных запусков)
    mode='append' — добавление батча (подходит для продакшн-DAG, когда run_date — ключ)
    """
    if save_csv_path:
        features.to_csv(save_csv_path, index=False)
        print(f"✅ Сохранено в CSV: {save_csv_path}")

    engine = create_engine(conn_str)

    features.to_sql(
        name=table_name,
        con=engine,
        if_exists=mode,
        index=False,
        chunksize=10000,
    )
    print(f"✅ Сохранено в PostgreSQL: {table_name} (mode={mode})")
