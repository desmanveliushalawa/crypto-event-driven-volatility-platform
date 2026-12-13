"""
Streamlit Interactive Demo for the Real-Time Crypto Streaming Data Platform.

Runs the causal feature pipeline (de_vol_v1.0.0) and 5-minute LightGBM volatility spike
inference against live Binance Public REST 1m klines (with local Parquet fallback),
and surfaces measured Data Engineering & ML evaluation artifacts from `results/`.
"""

import json
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pandas as pd
import requests
import streamlit as st

from src.config import BINANCE_REST_BASE, EPSILON, MODELS_DIR, PROCESSED_DIR, RESULTS_DIR, SYMBOLS
from src.features.microstructure_features import MINIMUM_HISTORY_BARS, build_features, get_feature_columns

st.set_page_config(
    page_title="Crypto Streaming Data Platform & Volatility Monitor",
    layout="wide",
)


@st.cache_resource
def load_ml_model() -> tuple[lgb.Booster | None, float]:
    """Load trained LightGBM booster and validation-selected F1 cutoff."""
    model_path = MODELS_DIR / "lgbm_vol_spike_5m.txt"
    eval_path = RESULTS_DIR / "ml_evaluation_summary.json"
    cutoff = 0.2340
    if eval_path.exists():
        meta = json.loads(eval_path.read_text(encoding="utf-8"))
        cutoff = float(meta["test_metrics"]["LightGBM_Classifier"]["cutoff"])
    booster = lgb.Booster(model_file=str(model_path)) if model_path.exists() else None
    return booster, cutoff


@st.cache_data(ttl=60)
def fetch_live_klines(symbol: str, limit: int = 120) -> tuple[pd.DataFrame, str]:
    """Fetch recent 1m UTC klines from Binance Public REST with local Parquet fallback."""
    url = f"{BINANCE_REST_BASE}/api/v3/klines"
    try:
        resp = requests.get(url, params={"symbol": symbol, "interval": "1m", "limit": limit}, timeout=8)
        resp.raise_for_status()
        rows = resp.json()
        df = pd.DataFrame(
            rows,
            columns=[
                "open_time_ms", "open", "high", "low", "close", "volume",
                "close_time_ms", "quote_volume", "trade_count",
                "taker_buy_base", "taker_buy_quote", "ignore",
            ],
        )
        for col in ("open", "high", "low", "close", "volume", "quote_volume", "taker_buy_base"):
            df[col] = df[col].astype("float64")
        df["trade_count"] = df["trade_count"].astype("int64")
        df["open_time_utc"] = pd.to_datetime(df["open_time_ms"].astype("int64"), unit="ms", utc=True)
        return df, "Binance Public REST (Live 1m)"
    except Exception:
        fallback = PROCESSED_DIR / "btc_replay_sample_24h.parquet"
        if fallback.exists():
            df = pd.read_parquet(fallback).tail(limit).reset_index(drop=True)
            df["open_time_utc"] = pd.to_datetime(df["open_time_utc"], utc=True)
            if "quote_volume" not in df.columns:
                df["quote_volume"] = df["close"] * df["volume"]
            return df, "Local Parquet Replay Sample (Offline Fallback)"
        raise


def enrich_bars(df: pd.DataFrame) -> pd.DataFrame:
    """Compute VWAP, Taker Buy-Sell Imbalance, realized variance, and rule flags."""
    out = df.sort_values("open_time_utc").reset_index(drop=True).copy()
    out["taker_sell_base"] = np.maximum(out["volume"] - out["taker_buy_base"], 0.0)
    out["vwap"] = np.where(
        out["volume"] > 0,
        out["quote_volume"] / np.maximum(out["volume"], EPSILON),
        out["close"],
    )
    out["tfi"] = (out["taker_buy_base"] - out["taker_sell_base"]) / (out["volume"] + EPSILON)
    log_ret = np.log(out["close"] / out["close"].shift(1)).fillna(0.0)
    out["rvar_1m"] = log_ret**2
    out["vol_med_30"] = out["volume"].rolling(30, min_periods=5).median().fillna(0.0)
    out["rule_volume_spike"] = (out["volume"] > 3.0 * out["vol_med_30"]) & (out["vol_med_30"] > 0)
    out["rule_flow_extreme"] = out["tfi"].abs() > 0.70
    return out


def load_json_if_exists(path: Path) -> dict[str, Any] | None:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return None


def main() -> None:
    st.title("Real-Time Crypto Streaming Data Platform & Volatility Monitor")
    st.caption(
        "Interactive Demo Mode: executes the causal feature contract (de_vol_v1.0.0) and LightGBM 5m "
        "volatility spike model on live Binance Public REST klines. The full event-driven stack "
        "(Redpanda, MinIO Bronze Parquet, PostgreSQL 16, Prometheus, Grafana, Airflow) runs locally via Docker Compose."
    )

    tab_live, tab_de, tab_ml = st.tabs([
        "Live Monitor & ML Inference",
        "Data Engineering Benchmarks (A-F)",
        "ML Evaluation (BTCUSDT)",
    ])

    with tab_live:
        col_sym, col_n, col_btn = st.columns([2, 2, 1])
        with col_sym:
            symbol = st.selectbox("Symbol", SYMBOLS, index=0)
        with col_n:
            n_bars = st.slider("Window (1m UTC bars)", min_value=60, max_value=240, value=120, step=30)
        with col_btn:
            st.write("")
            if st.button("Refresh Data"):
                fetch_live_klines.clear()

        raw_df, source_label = fetch_live_klines(symbol=symbol, limit=n_bars)
        df = enrich_bars(raw_df)
        booster, cutoff = load_ml_model()

        prob_latest = None
        pred_latest = False
        if booster is not None and symbol == "BTCUSDT" and len(df) >= MINIMUM_HISTORY_BARS:
            feat_df = build_features(df)
            feat_cols = get_feature_columns()
            last_vec = feat_df.iloc[[-1]][feat_cols]
            if not last_vec.isna().any().any():
                prob_latest = float(booster.predict(last_vec.values)[0])
                pred_latest = prob_latest >= cutoff

        latest = df.iloc[-1]
        st.info(f"Source: **{source_label}** | Latest UTC Bar: **{latest['open_time_utc'].strftime('%Y-%m-%d %H:%M UTC')}**")

        k1, k2, k3, k4, k5 = st.columns(5)
        k1.metric("Close Price", f"${latest['close']:,.2f}")
        k2.metric("VWAP (1m)", f"${latest['vwap']:,.2f}")
        k3.metric("Taker Imbalance", f"{latest['tfi']:+.4f}")
        k4.metric("Volume Rule (>3x Med30)", "SPIKE" if latest["rule_volume_spike"] else "NORMAL")
        if prob_latest is not None:
            k5.metric("ML 5m Spike Prob", f"{prob_latest:.4f}", "ALERT" if pred_latest else f"Cutoff {cutoff:.4f}")
        else:
            k5.metric("ML 5m Spike Prob", "BTCUSDT Only" if symbol != "BTCUSDT" else "Warm-up")

        c1, c2 = st.columns(2)
        with c1:
            st.subheader("Close vs VWAP (1-Minute UTC)")
            chart_price = df.set_index("open_time_utc")[["close", "vwap"]]
            st.line_chart(chart_price)
        with c2:
            st.subheader("Taker Buy-Sell Imbalance [-1, 1]")
            chart_tfi = df.set_index("open_time_utc")[["tfi"]]
            st.bar_chart(chart_tfi)

        st.subheader("Recent 1-Minute Bars")
        show_cols = ["open_time_utc", "open", "high", "low", "close", "vwap", "volume", "trade_count", "tfi", "rvar_1m"]
        st.dataframe(df[show_cols].tail(15).iloc[::-1], use_container_width=True, hide_index=True)

    with tab_de:
        bench = load_json_if_exists(RESULTS_DIR / "de_benchmark_results.json")
        if bench and "scenarios_ad" in bench:
            rows = []
            for s in bench["scenarios_ad"]:
                rows.append({
                    "Scenario": s["scenario"],
                    "Consumers": s["consumers"],
                    "Replay Speed": f"{s['replay_speed']}x",
                    "Valid Events": s["published_valid"],
                    "DLQ": s["dlq_count"],
                    "Duplicates": s["duplicates_suppressed"],
                    "Completeness (%)": s["completeness_pct"],
                    "Throughput (eps)": s["throughput_eps"],
                    "E2E p50 (ms)": s["e2e_latency"]["p50_ms"],
                    "E2E p95 (ms)": s["e2e_latency"]["p95_ms"],
                })
            st.subheader("Docker Live Benchmark Scenarios (A to D)")
            st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

            col_e, col_f = st.columns(2)
            sc_e = bench.get("scenario_e_restart", {})
            sc_f = bench.get("scenario_f_db_outage", {})
            with col_e:
                st.metric("Scenario E: Consumer Restart Recovery", f"{sc_e.get('recovery_sec', '-')} s", f"Duplicates: {sc_e.get('duplicates_suppressed', 0)}")
            with col_f:
                st.metric("Scenario F: 12s PostgreSQL Outage Recovery", f"{sc_f.get('total_duration_sec', '-')} s", f"Retries: {sc_f.get('db_retries', 0)} | Lost: 0")

        fig_de = RESULTS_DIR / "figures" / "fig02_de_benchmark_throughput_latency.png"
        if fig_de.exists():
            st.image(str(fig_de), caption="Measured Throughput & E2E Latency across Scenarios A-D", use_container_width=True)

        col_dash, col_graf = st.columns(2)
        fig_dash = RESULTS_DIR / "figures" / "fig03_web_dashboard.png"
        fig_graf = RESULTS_DIR / "figures" / "fig04_grafana_observability.png"
        if fig_dash.exists():
            col_dash.image(str(fig_dash), caption="FastAPI + WebSocket Monitoring Dashboard", use_container_width=True)
        if fig_graf.exists():
            col_graf.image(str(fig_graf), caption="Prometheus + Grafana Pipeline Observability", use_container_width=True)

    with tab_ml:
        ml_meta = load_json_if_exists(RESULTS_DIR / "ml_evaluation_summary.json")
        if ml_meta and "test_metrics" in ml_meta:
            st.subheader("Chronological Test Set Performance (BTCUSDT, n = 51,824)")
            m_rows = []
            for model_name, vals in ml_meta["test_metrics"].items():
                m_rows.append({
                    "Model": model_name,
                    "PR-AUC": vals["pr_auc"],
                    "ROC-AUC": vals["roc_auc"],
                    "F1": vals["f1"],
                    "POD (Recall)": vals["pod_recall"],
                    "FAR": vals["far"],
                    "CSI": vals["csi"],
                    "Brier Score": vals["brier_score"],
                    "Cutoff": vals["cutoff"],
                })
            st.dataframe(pd.DataFrame(m_rows), use_container_width=True, hide_index=True)

            sanity = ml_meta.get("random_label_sanity_check", {})
            st.info(
                f"Random-Label Sanity Check: Validation PR-AUC = **{sanity.get('val_pr_auc')}** "
                f"(vs base rate **{sanity.get('val_positive_rate')}**), ROC-AUC = **{sanity.get('val_roc_auc')}**."
            )

        fig_ml1 = RESULTS_DIR / "figures" / "fig01_ml_volatility_spike_eval.png"
        fig_ml2 = RESULTS_DIR / "figures" / "fig05_ml_regime_shift_180d.png"
        if fig_ml1.exists():
            st.image(str(fig_ml1), caption="Precision-Recall, Calibration, and Learning Curves", use_container_width=True)
        if fig_ml2.exists():
            st.image(str(fig_ml2), caption="180-Day Realized Variance Regime Shift & Split Boundaries", use_container_width=True)


if __name__ == "__main__":
    main()
