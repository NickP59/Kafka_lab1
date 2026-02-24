import streamlit as st
from kafka import KafkaConsumer
import json
import pandas as pd
import plotly.graph_objects as go
import time


st.set_page_config(page_title="Energy Monitoring", layout="wide")
st.title("Energy Monitoring Dashboard")

if "data" not in st.session_state:
    st.session_state.data = []

if "paused" not in st.session_state:
    st.session_state.paused = False

@st.cache_resource
def get_consumer():
    import time
    from kafka.errors import NoBrokersAvailable

    for i in range(10):
        try:
            consumer = KafkaConsumer(
                "processed-data",
                bootstrap_servers=[
                    "kafka-1:9092",
                    "kafka-2:9092",
                    "kafka-3:9092"
                ],
                # auto_offset_reset="latest",
                # enable_auto_commit=False,
                auto_offset_reset="earliest",
                group_id="streamlit-group",
                enable_auto_commit=True,
                value_deserializer=lambda x: json.loads(x.decode("utf-8"))
            )
            return consumer
        except NoBrokersAvailable:
            print("Kafka not ready, retrying...")
            time.sleep(5)

    raise Exception("Kafka not available after retries")

consumer = get_consumer()



st.sidebar.header("⚙ Settings")

rolling_window = st.sidebar.slider("Rolling Window", 5, 100, 20)
time_filter = st.sidebar.slider("Show last N minutes", 1, 60, 10)

healthy_threshold = st.sidebar.slider("Healthy Threshold", 0.01, 0.2, 0.05)
warning_threshold = st.sidebar.slider("Warning Threshold", 0.05, 0.3, 0.15)

show_anomalies = st.sidebar.checkbox("Show Anomalies", True)

if st.sidebar.button("Pause / Resume"):
    st.session_state.paused = not st.session_state.paused

if st.sidebar.button("Clear Data"):
    st.session_state.data = []

template = "plotly_dark"



if not st.session_state.paused:
    messages = consumer.poll(timeout_ms=500, max_records=100)

    for tp, msgs in messages.items():
        for msg in msgs:
            data = msg.value
            if not all(k in data for k in ["timestamp", "power", "temperature", "anomaly"]):
                continue

            st.session_state.data.append({
                "timestamp": data["timestamp"],
                "power": float(data["power"]),
                "temperature": float(data["temperature"]),
                "anomaly": int(data["anomaly"])
            })


if len(st.session_state.data) > 1000:
    st.session_state.data = st.session_state.data[-1000:]

if not st.session_state.data:
    st.info("Waiting for data...")
    time.sleep(2)
    st.rerun()



df = pd.DataFrame(st.session_state.data)
df["timestamp"] = pd.to_datetime(df["timestamp"])
df = df.sort_values("timestamp").reset_index(drop=True)

time_limit = df["timestamp"].max() - pd.Timedelta(minutes=time_filter)
df = df[df["timestamp"] >= time_limit]

df["rolling_power"] = df["power"].rolling(window=rolling_window, min_periods=1).mean()
df["rolling_anomaly_rate"] = df["anomaly"].rolling(50, min_periods=1).mean()

anomaly_rate = df["anomaly"].mean()


status_container = st.container()
with status_container:
    if anomaly_rate < healthy_threshold:
        st.success("System Healthy")
    elif anomaly_rate < warning_threshold:
        st.warning("Moderate Risk")
    else:
        st.error("High Risk")


alert_container = st.container()
with alert_container:
    if df.iloc[-1]["anomaly"] == 1:
        st.error("Live anomaly detected!")
    else:
        st.info("No active anomaly")



col1, col2, col3, col4 = st.columns(4)
col1.metric("Total Readings", len(df))
col2.metric("Anomalies", int(df["anomaly"].sum()))
col3.metric("Avg Power", round(df["power"].mean(), 2))
col4.metric("Max Power", round(df["power"].max(), 2))

st.divider()



tab1, tab2, tab3 = st.tabs(["Overview", "Anomalies", "Correlation"])



with tab1:

    fig_gauge = go.Figure(go.Indicator(
        mode="gauge+number",
        value=df["power"].iloc[-1],
        title={'text': "Current Power"},
        gauge={'axis': {'range': [0, df["power"].max() * 1.2]}}
    ))

    fig_gauge.update_layout(
        title="Current Power Level",
        template=template,
        height=300
    )

    st.plotly_chart(fig_gauge, width="stretch")

    fig1 = go.Figure()
    fig1.add_trace(go.Scatter(
        x=df["timestamp"],
        y=df["power"],
        mode="lines",
        name="Power"
    ))

    fig1.add_trace(go.Scatter(
        x=df["timestamp"],
        y=df["rolling_power"],
        mode="lines",
        name="Rolling Avg"
    ))

    if show_anomalies:
        anomaly_df = df[df["anomaly"] == 1]
        fig1.add_trace(go.Scatter(
            x=anomaly_df["timestamp"],
            y=anomaly_df["power"],
            mode="markers",
            marker=dict(color="red", size=8),
            name="Anomaly"
        ))

    fig1.update_layout(
        title="Power Consumption Over Time",
        xaxis_title="Timestamp",
        yaxis_title="Power (kW)",
        legend_title="Metrics",
        template=template,
        hovermode="x unified"
    )

    st.plotly_chart(fig1, width="stretch")



with tab2:

    fig_rate = go.Figure()
    fig_rate.add_trace(go.Scatter(
        x=df["timestamp"],
        y=df["rolling_anomaly_rate"],
        mode="lines",
        name="Rolling Anomaly Rate"
    ))

    fig_rate.update_layout(
        title="Rolling Anomaly Rate Over Time",
        xaxis_title="Timestamp",
        yaxis_title="Anomaly Rate",
        template=template
    )

    st.plotly_chart(fig_rate, width="stretch")

    df["minute"] = df["timestamp"].dt.floor("min")
    anomaly_trend = df.groupby("minute")["anomaly"].sum().reset_index()

    fig_bar = go.Figure()
    fig_bar.add_trace(go.Bar(
        x=anomaly_trend["minute"],
        y=anomaly_trend["anomaly"],
        name="Anomalies per Minute"
    ))

    fig_bar.update_layout(
        title="Anomaly Frequency per Minute",
        xaxis_title="Time",
        yaxis_title="Anomaly Count",
        template=template
    )

    st.plotly_chart(fig_bar, width="stretch")

    st.subheader("Last 10 Records")
    st.dataframe(df.tail(10), width="stretch")



with tab3:

    fig_scatter = go.Figure()
    fig_scatter.add_trace(go.Scatter(
        x=df["temperature"],
        y=df["power"],
        mode="markers",
        marker=dict(
            color=df["anomaly"],
            colorscale="RdYlGn_r",
            showscale=True
        )
    ))

    fig_scatter.update_layout(
        title="Power vs Temperature Correlation",
        xaxis_title="Temperature (°C)",
        yaxis_title="Power (kW)",
        template=template
    )

    st.plotly_chart(fig_scatter, width="stretch")


time.sleep(2)
st.rerun()
