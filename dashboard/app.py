import glob
import os
import re

import pandas as pd
import plotly.express as px
import streamlit as st


# PAGE CONFIG

st.set_page_config(
    page_title="AirPulse | Air Quality Intelligence",
    page_icon="🌍",
    layout="wide",
    initial_sidebar_state="collapsed"
)


# CUSTOM CSS

st.markdown("""
<style>

.stApp {
    background-color: #f4f7fb;
}

.block-container {
    padding-top: 1.5rem;
    padding-bottom: 2rem;
    max-width: 1450px;
}

.hero {
    background: #0b1f33;
    padding: 28px 34px;
    border-radius: 18px;
    margin-bottom: 22px;
}

.hero-title {
    color: #ffffff;
    font-size: 36px;
    font-weight: 800;
    margin-bottom: 5px;
}

.hero-subtitle {
    color: #b9d5e8;
    font-size: 16px;
}

.live-status {
    display: inline-block;
    margin-top: 16px;
    padding: 7px 14px;
    border-radius: 20px;
    background: #123c36;
    color: #65e6b3;
    font-size: 13px;
    font-weight: 700;
}

.section-title {
    color: #102a43;
    font-size: 22px;
    font-weight: 750;
    margin-top: 18px;
    margin-bottom: 12px;
}

.kpi-card {
    background: #ffffff;
    border: 1px solid #e1e8ef;
    border-radius: 15px;
    padding: 20px;
    min-height: 125px;
    box-shadow: 0 3px 12px rgba(15, 35, 55, 0.05);
}

.kpi-label {
    color: #60758a;
    font-size: 13px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.4px;
}

.kpi-value {
    color: #102a43;
    font-size: 30px;
    font-weight: 800;
    margin-top: 8px;
}

.kpi-unit {
    color: #7890a5;
    font-size: 13px;
}

.status-hotspot {
    background: #fff3f0;
    border-left: 5px solid #e04b39;
    padding: 18px 20px;
    border-radius: 12px;
}

.status-normal {
    background: #eefaf5;
    border-left: 5px solid #20a777;
    padding: 18px 20px;
    border-radius: 12px;
}

.status-title {
    color: #263b4d;
    font-size: 18px;
    font-weight: 750;
}

.status-text {
    color: #60758a;
    font-size: 14px;
    margin-top: 5px;
}

.ml-panel {
    background: #0b1f33;
    border-radius: 16px;
    padding: 24px;
    color: white;
    min-height: 270px;
}

.ml-title {
    font-size: 21px;
    font-weight: 750;
    color: white;
}

.ml-description {
    color: #b9d5e8;
    font-size: 14px;
    line-height: 1.6;
    margin-top: 8px;
}

.accuracy {
    color: #63e6b3;
    font-size: 32px;
    font-weight: 800;
    margin-top: 15px;
}

.feature-tag {
    display: inline-block;
    background: #163653;
    color: #d8e9f5;
    padding: 5px 9px;
    margin: 4px 3px 0 0;
    border-radius: 7px;
    font-size: 12px;
}

.pipeline {
    background: #ffffff;
    border: 1px solid #e1e8ef;
    border-radius: 16px;
    padding: 22px;
    box-shadow: 0 3px 12px rgba(15, 35, 55, 0.04);
}

.pipeline-step {
    background: #edf6fb;
    border: 1px solid #d6e8f2;
    border-radius: 10px;
    padding: 13px 8px;
    text-align: center;
    color: #163653;
    font-weight: 700;
    font-size: 13px;
}

.footer {
    text-align: center;
    color: #7b8fa3;
    font-size: 12px;
    padding-top: 30px;
    padding-bottom: 10px;
}

.refresh-info {
    text-align: right;
    color: #7b8fa3;
    font-size: 12px;
    margin-bottom: 5px;
}

</style>
""", unsafe_allow_html=True)


# DATA PATHS

PREDICTION_PATH = "data/processed/predictions"
HOTSPOT_PATH = "data/processed/final_results"


# READ PARTITIONED PARQUET DATA

def load_partitioned_parquet(base_path):

    files = glob.glob(
        os.path.join(
            base_path,
            "**",
            "*.parquet"
        ),
        recursive=True
    )

    if not files:
        return pd.DataFrame()

    frames = []

    for file in files:

        try:

            df = pd.read_parquet(file)

            # Recover Spark partition value
            # Example:
            # batch_id=17/part-xxxxx.parquet

            match = re.search(
                r"batch_id=(\d+)",
                file
            )

            if match:

                batch_id = int(
                    match.group(1)
                )

                if "batch_id" not in df.columns:

                    df["batch_id"] = batch_id

            frames.append(df)

        except Exception:

            continue

    if not frames:
        return pd.DataFrame()

    result = pd.concat(
        frames,
        ignore_index=True
    )

    result = result.drop_duplicates()

    return result


# LIVE DASHBOARD
# This entire function reruns automatically every 5 seconds.

@st.fragment(run_every="5s")
def live_dashboard():

    # LOAD FRESH DATA

    predictions = load_partitioned_parquet(
        PREDICTION_PATH
    )

    hotspots = load_partitioned_parquet(
        HOTSPOT_PATH
    )


    # NO DATA STATE

    if predictions.empty:

        st.warning(
            "Waiting for streaming data from Kafka → Spark → Parquet..."
        )

        return


    # PREPARE PREDICTION DATA

    predictions["date"] = pd.to_datetime(
        predictions["date"],
        errors="coerce"
    )

    predictions["batch_id"] = pd.to_numeric(
        predictions["batch_id"],
        errors="coerce"
    )

    predictions = predictions.dropna(
        subset=["batch_id"]
    )

    predictions["batch_id"] = predictions[
        "batch_id"
    ].astype(int)

    predictions = predictions.sort_values(
        ["batch_id", "date"]
    )


    # PREPARE HOTSPOT DATA

    if not hotspots.empty:

        hotspots["batch_id"] = pd.to_numeric(
            hotspots["batch_id"],
            errors="coerce"
        )

        hotspots = hotspots.dropna(
            subset=["batch_id"]
        )

        hotspots["batch_id"] = hotspots[
            "batch_id"
        ].astype(int)


    # CURRENT LOCATION

    latest_row = predictions.iloc[-1]

    city = latest_row["city"]
    location = latest_row["location"]

    average_pm25 = predictions[
        "pm25"
    ].mean()

    maximum_pm25 = predictions[
        "pm25"
    ].max()

    reading_count = len(
        predictions
    )

    batch_count = predictions[
        "batch_id"
    ].nunique()


    # REFRESH INDICATOR

    st.markdown(
        """
        <div class="refresh-info">
        ● Streaming simulation · Auto-refreshing every 5 seconds
        </div>
        """,
        unsafe_allow_html=True
    )


    # LOCATION

    st.markdown(
        f"""
        <div class="section-title">
        📍 {location}, {city}
        </div>
        """,
        unsafe_allow_html=True
    )


    # HOTSPOT STATUS

    if not hotspots.empty:

        latest_hotspot = (
            hotspots
            .sort_values("batch_id")
            .iloc[-1]
        )

        hotspot_status = (
            latest_hotspot["hotspot_status"]
        )

    else:

        hotspot_status = "NORMAL"


    if hotspot_status == "HOTSPOT":

        st.markdown(
            """
            <div class="status-hotspot">

            <div class="status-title">
            🔥 POLLUTION HOTSPOT DETECTED
            </div>

            <div class="status-text">
            Spark streaming analysis has identified
            elevated PM2.5 concentration at the
            monitored location.
            </div>

            </div>
            """,
            unsafe_allow_html=True
        )

    else:

        st.markdown(
            """
            <div class="status-normal">

            <div class="status-title">
            ✓ NO ACTIVE HOTSPOT
            </div>

            <div class="status-text">
            No active pollution hotspot detected
            in the latest processed batch.
            </div>

            </div>
            """,
            unsafe_allow_html=True
        )


    # KPI SECTION

    st.markdown(
        '<div class="section-title">Monitoring Overview</div>',
        unsafe_allow_html=True
    )

    k1, k2, k3, k4 = st.columns(4)


    with k1:

        st.markdown(
            f"""
            <div class="kpi-card">

            <div class="kpi-label">
            Average PM2.5
            </div>

            <div class="kpi-value">
            {average_pm25:.1f}
            </div>

            <div class="kpi-unit">
            µg/m³
            </div>

            </div>
            """,
            unsafe_allow_html=True
        )


    with k2:

        st.markdown(
            f"""
            <div class="kpi-card">

            <div class="kpi-label">
            Maximum PM2.5
            </div>

            <div class="kpi-value">
            {maximum_pm25:.0f}
            </div>

            <div class="kpi-unit">
            µg/m³
            </div>

            </div>
            """,
            unsafe_allow_html=True
        )


    with k3:

        st.markdown(
            f"""
            <div class="kpi-card">

            <div class="kpi-label">
            Streaming Readings
            </div>

            <div class="kpi-value">
            {reading_count}
            </div>

            <div class="kpi-unit">
            processed records
            </div>

            </div>
            """,
            unsafe_allow_html=True
        )


    with k4:

        st.markdown(
            f"""
            <div class="kpi-card">

            <div class="kpi-label">
            Processing Batches
            </div>

            <div class="kpi-value">
            {batch_count}
            </div>

            <div class="kpi-unit">
            Spark batches
            </div>

            </div>
            """,
            unsafe_allow_html=True
        )


    # ANALYTICS

    st.markdown(
        '<div class="section-title">Pollution Analytics</div>',
        unsafe_allow_html=True
    )

    left, right = st.columns(
        [1.7, 1]
    )


    # PM2.5 TREND

    with left:

        trend = (
            predictions
            .sort_values("date")
            .groupby(
                "date",
                as_index=False
            )["pm25"]
            .mean()
        )

        fig = px.line(
            trend,
            x="date",
            y="pm25",
            markers=True,
            title="PM2.5 Streaming Trend"
        )

        fig.update_traces(
            line_width=3,
            marker_size=7
        )

        fig.update_layout(
            height=390,
            paper_bgcolor="white",
            plot_bgcolor="white",
            font=dict(
                color="#263b4d"
            ),
            title_font=dict(
                size=20,
                color="#102a43"
            ),
            xaxis_title="Date",
            yaxis_title="PM2.5 (µg/m³)",
            margin=dict(
                l=20,
                r=20,
                t=60,
                b=20
            )
        )

        st.plotly_chart(
            fig,
            width="stretch"
        )


    # AI PREDICTION DISTRIBUTION

    with right:

        prediction_counts = (
            predictions[
                "predicted_level"
            ]
            .value_counts()
            .reset_index()
        )

        prediction_counts.columns = [
            "level",
            "count"
        ]

        fig_prediction = px.bar(
            prediction_counts,
            x="level",
            y="count",
            title="AI Pollution Predictions",
            text="count"
        )

        fig_prediction.update_layout(
            height=390,
            paper_bgcolor="white",
            plot_bgcolor="white",
            font=dict(
                color="#263b4d"
            ),
            title_font=dict(
                size=20,
                color="#102a43"
            ),
            xaxis_title="Predicted Level",
            yaxis_title="Readings",
            margin=dict(
                l=20,
                r=20,
                t=60,
                b=20
            )
        )

        fig_prediction.update_traces(
            textposition="outside"
        )

        st.plotly_chart(
            fig_prediction,
            width="stretch"
        )


    # AI ENGINE

    st.markdown(
        '<div class="section-title">AI Prediction Engine</div>',
        unsafe_allow_html=True
    )

    ml_col, reading_col = st.columns(2)


    with ml_col:

        st.markdown(
            """
            <div class="ml-panel">

            <div class="ml-title">
            🤖 Random Forest Prediction Engine
            </div>

            <div class="ml-description">
            The trained machine learning pipeline predicts
            pollution severity using multiple environmental
            parameters and location context.
            </div>

            <div class="accuracy">
            75.60%
            </div>

            <div class="ml-description">
            Model accuracy
            </div>

            <div style="margin-top:12px;">

            <span class="feature-tag">PM10</span>
            <span class="feature-tag">O3</span>
            <span class="feature-tag">NO2</span>
            <span class="feature-tag">SO2</span>
            <span class="feature-tag">CO</span>
            <span class="feature-tag">Month</span>
            <span class="feature-tag">City</span>
            <span class="feature-tag">Location</span>

            </div>

            </div>
            """,
            unsafe_allow_html=True
        )


    with reading_col:

        latest_prediction = (
            latest_row["predicted_level"]
        )

        latest_pm25 = (
            latest_row["pm25"]
        )

        latest_date = (
            latest_row["date"]
            .strftime("%d %b %Y")
        )

        st.markdown(
            f"""
            <div class="kpi-card"
            style="min-height:270px;">

            <div class="kpi-label">
            Latest AI Assessment
            </div>

            <div class="kpi-value">
            {latest_prediction}
            </div>

            <div style="
            color:#60758a;
            font-size:15px;
            margin-top:10px;
            ">
            PM2.5:
            <strong>
            {latest_pm25:.0f} µg/m³
            </strong>
            </div>

            <div style="
            color:#60758a;
            font-size:14px;
            margin-top:8px;
            ">
            Monitoring date:
            {latest_date}
            </div>

            <div style="
            color:#60758a;
            font-size:14px;
            margin-top:8px;
            ">
            Location:
            {location}, {city}
            </div>

            </div>
            """,
            unsafe_allow_html=True
        )


    # HOTSPOT MONITORING

    st.markdown(
        '<div class="section-title">🔥 Hotspot Monitoring</div>',
        unsafe_allow_html=True
    )

    if not hotspots.empty:

        hotspot_display = (
            hotspots
            .sort_values(
                "batch_id",
                ascending=False
            )
            .drop_duplicates(
                subset=[
                    "city",
                    "location"
                ]
            )
        )

        hotspot_display = hotspot_display[
            [
                "city",
                "location",
                "avg_pm25",
                "max_pm25",
                "reading_count",
                "hotspot_status",
                "batch_id"
            ]
        ].copy()

        hotspot_display.columns = [
            "City",
            "Location",
            "Average PM2.5",
            "Maximum PM2.5",
            "Readings",
            "Status",
            "Batch"
        ]

        st.dataframe(
            hotspot_display,
            width="stretch",
            hide_index=True
        )


    # RECENT STREAMING PREDICTIONS

    st.markdown(
        '<div class="section-title">Recent Streaming Predictions</div>',
        unsafe_allow_html=True
    )

    recent_data = (
        predictions
        .sort_values(
            ["batch_id", "date"],
            ascending=False
        )
        .head(10)
        .copy()
    )

    recent_data = recent_data[
        [
            "city",
            "location",
            "date",
            "pm25",
            "pm10",
            "predicted_level",
            "batch_id"
        ]
    ]

    recent_data.columns = [
        "City",
        "Location",
        "Date",
        "PM2.5",
        "PM10",
        "AI Prediction",
        "Batch"
    ]

    st.dataframe(
        recent_data,
        width="stretch",
        hide_index=True
    )


    # PIPELINE

    st.markdown(
        '<div class="section-title">⚡ Real-Time Data Pipeline</div>',
        unsafe_allow_html=True
    )

    st.markdown(
        """
        <div class="pipeline">

        <div style="
        color:#60758a;
        font-size:13px;
        margin-bottom:15px;
        ">
        Live processing architecture
        </div>

        <div style="
        display:flex;
        align-items:center;
        justify-content:space-between;
        gap:8px;
        flex-wrap:wrap;
        ">

        <div class="pipeline-step">
        🐍<br>
        Python Producer
        </div>

        <div style="
        font-size:24px;
        color:#1aa6a6;
        ">
        →
        </div>

        <div class="pipeline-step">
        ⚡<br>
        Kafka
        </div>

        <div style="
        font-size:24px;
        color:#1aa6a6;
        ">
        →
        </div>

        <div class="pipeline-step">
        🔥<br>
        Spark
        </div>

        <div style="
        font-size:24px;
        color:#1aa6a6;
        ">
        →
        </div>

        <div class="pipeline-step">
        🤖<br>
        Random Forest
        </div>

        <div style="
        font-size:24px;
        color:#1aa6a6;
        ">
        →
        </div>

        <div class="pipeline-step">
        📍<br>
        Hotspot Detection
        </div>

        <div style="
        font-size:24px;
        color:#1aa6a6;
        ">
        →
        </div>

        <div class="pipeline-step">
        📦<br>
        Parquet
        </div>

        <div style="
        font-size:24px;
        color:#1aa6a6;
        ">
        →
        </div>

        <div class="pipeline-step">
        🌍<br>
        AirPulse
        </div>

        </div>

        </div>
        """,
        unsafe_allow_html=True
    )


# STATIC HEADER

st.markdown(
    """
    <div class="hero">

    <div class="hero-title">
    🌍 AIRPULSE
    </div>

    <div class="hero-subtitle">
    Real-Time Air Quality Monitoring &
    Pollution Hotspot Prediction
    </div>

    <div class="live-status">
    ● STREAMING SYSTEM ACTIVE
    </div>

    </div>
    """,
    unsafe_allow_html=True
)


live_dashboard()


# FOOTER

st.markdown(
    """
    <div class="footer">
    AirPulse · Real-Time Air Quality Monitoring &
    Pollution Hotspot Prediction ·
    Python · Kafka · PySpark · Random Forest ·
    Parquet · Streamlit
    </div>
    """,
    unsafe_allow_html=True
)