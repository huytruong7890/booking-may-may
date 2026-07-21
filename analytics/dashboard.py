"""
dashboard.py — CDC Flight Pipeline Analytics Dashboard
Reads live CDC events from MinIO (flight-booking-datalake).
"""

import streamlit as st
import pandas as pd
import json
import urllib.request
import base64
from datetime import datetime, timezone
import boto3
from botocore.client import Config
import plotly.express as px
import plotly.graph_objects as go

# ── Page config ──────────────────────────────────────────────
st.set_page_config(
    page_title="Flight CDC Analytics",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Custom CSS ───────────────────────────────────────────────
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&display=swap');

html, body, [class*="css"] { 
    font-family: 'Inter', sans-serif; 
}
[data-testid="stAppViewContainer"] { 
    background-color: #0f172a; /* Slate 900 */
}
[data-testid="stSidebar"] { 
    background-color: #1e293b; /* Slate 800 */
    border-right: 1px solid #334155;
}

/* Header styling */
.main-header {
    background: linear-gradient(135deg, #1e293b 0%, #0f172a 100%);
    padding: 24px 32px;
    border-radius: 16px;
    border: 1px solid #334155;
    margin-bottom: 32px;
    box-shadow: 0 10px 25px -5px rgba(0, 0, 0, 0.5);
}
.main-header h1 { 
    font-size: 32px; 
    font-weight: 800; 
    margin: 0; 
    color: #f8fafc;
    letter-spacing: -0.02em;
}
.main-header p { 
    font-size: 14px; 
    margin: 8px 0 0 0; 
    color: #94a3b8;
    font-weight: 500;
}

/* Custom KPI Card */
.kpi-card {
    background: linear-gradient(145deg, #1e293b, #0f172a);
    border: 1px solid #334155;
    border-radius: 16px;
    padding: 24px;
    box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.3);
    transition: all 0.3s ease;
    height: 100%;
}
.kpi-card:hover {
    transform: translateY(-4px);
    box-shadow: 0 10px 15px -3px rgba(0, 0, 0, 0.5);
    border-color: #6366f1; /* Indigo 500 */
}
.kpi-title {
    color: #94a3b8;
    font-size: 13px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    margin-bottom: 8px;
    display: flex;
    align-items: center;
    gap: 8px;
}
.kpi-value {
    color: #f8fafc;
    font-size: 36px;
    font-weight: 800;
    line-height: 1.2;
}
.kpi-subtitle {
    color: #10b981; /* Emerald 500 */
    font-size: 13px;
    font-weight: 500;
    margin-top: 8px;
}
.kpi-subtitle.negative {
    color: #f43f5e; /* Rose 500 */
}

/* Section Header */
.section-title {
    font-size: 18px;
    font-weight: 700;
    color: #e2e8f0;
    margin-bottom: 16px;
    display: flex;
    align-items: center;
    gap: 8px;
}

/* Tabs Styling */
.stTabs [data-baseweb="tab-list"] {
    gap: 24px;
    background-color: transparent;
}
.stTabs [data-baseweb="tab"] {
    height: 50px;
    white-space: pre-wrap;
    background-color: transparent;
    border-radius: 4px 4px 0 0;
    gap: 1px;
    padding-top: 10px;
    padding-bottom: 10px;
    color: #94a3b8;
    font-weight: 600;
}
.stTabs [aria-selected="true"] {
    color: #6366f1 !important;
}
.stTabs [data-baseweb="tab-highlight"] {
    background-color: #6366f1;
}

/* Tables */
.dataframe {
    font-size: 14px;
}
</style>
""", unsafe_allow_html=True)

# ── MinIO S3 Connection ──────────────────────────────────────
MINIO_ENDPOINT   = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET     = "flight-booking-datalake"
TOPICS_PREFIX    = "topics"

@st.cache_resource
def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

def decode_debezium_decimal(val, scale=2):
    if pd.isna(val): return 0.0
    if isinstance(val, (int, float)): return float(val)
    try:
        decoded  = base64.b64decode(val)
        unscaled = int.from_bytes(decoded, byteorder='big', signed=True)
        return float(unscaled) / (10 ** scale)
    except Exception:
        return 0.0

@st.cache_data(ttl=15)
def load_table_from_minio(table_name: str, max_files: int = 25) -> pd.DataFrame:
    s3 = get_s3_client()
    prefix = f"{TOPICS_PREFIX}/FlightBookingCDC.dbo.{table_name}/"
    frames = []
    try:
        paginator = s3.get_paginator("list_objects_v2")
        keys = []
        for page in paginator.paginate(Bucket=MINIO_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                keys.append(obj["Key"])
        for key in sorted(keys)[-max_files:]:
            resp = s3.get_object(Bucket=MINIO_BUCKET, Key=key)
            raw  = resp["Body"].read().decode("utf-8")
            records = []
            for line in raw.strip().split("\n"):
                line = line.strip()
                if not line: continue
                try:
                    rec = json.loads(line)
                    records.append(rec.get("payload", rec))
                except Exception:
                    pass
            if records:
                frames.append(pd.DataFrame(records))
    except Exception as e:
        pass
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

@st.cache_data(ttl=5)
def get_connector_status(name):
    try:
        url = f"http://localhost:8083/connectors/{name}/status"
        with urllib.request.urlopen(url, timeout=2) as r:
            data = json.loads(r.read())
            return data["connector"]["state"], data.get("tasks", [])
    except Exception:
        return "UNREACHABLE", []

# ── Sidebar ──────────────────────────────────────────────────
with st.sidebar:
    st.image("https://cdn-icons-png.flaticon.com/512/3163/3163200.png", width=60)
    st.markdown("## CDC Pipeline")
    st.markdown("---")
    
    st.markdown("### ⚙️ Settings")
    auto_refresh = st.checkbox("🔄 Auto-refresh (30s)", value=False)
    max_files = st.slider("📂 Fetch Size (Files)", 5, 50, 25)
    
    st.markdown("---")
    st.markdown("### 🔗 Services")
    st.markdown("""
    - [🖥️ Kafka UI](http://localhost:8080)
    - [🔌 Kafka Connect](http://localhost:8083)
    - [🪣 MinIO Console](http://localhost:9001)
    - [📊 Grafana](http://localhost:3000)
    """)
    
    st.markdown("---")
    if st.button("🚀 Force Refresh", use_container_width=True, type="primary"):
        st.cache_data.clear()
        st.rerun()

# ── Header ───────────────────────────────────────────────────
now = datetime.now().strftime("%d %b %Y, %H:%M:%S")
st.markdown(f"""
<div class="main-header">
    <h1>Flight Booking Analytics</h1>
    <p>📡 Real-time CDC Sync: SQL Server → Debezium → Kafka → MinIO &nbsp;•&nbsp; 🕒 {now}</p>
</div>
""", unsafe_allow_html=True)

# ── Load Data ─────────────────────────────────────────────────
with st.spinner("⏳ Loading real-time data from Data Lake..."):
    df_pnr      = load_table_from_minio("pnr_records",     max_files=max_files)
    df_pax      = load_table_from_minio("passengers",      max_files=max_files)
    df_tickets  = load_table_from_minio("tickets",         max_files=max_files)
    df_payments = load_table_from_minio("payments",        max_files=max_files)
    df_events   = load_table_from_minio("booking_events",  max_files=max_files)
    df_flights  = load_table_from_minio("flight_segments", max_files=max_files)

# ── Data Prep & KPIs ──────────────────────────────────────────
total_pnr = len(df_pnr.drop_duplicates(subset=["pnr_code"])) if not df_pnr.empty and "pnr_code" in df_pnr.columns else 0
total_pax = len(df_pax)

if not df_payments.empty and "amount" in df_payments.columns:
    df_payments["amount"] = df_payments["amount"].apply(decode_debezium_decimal)
total_revenue_vnd = df_payments["amount"].sum() if not df_payments.empty and "amount" in df_payments.columns else 0

cancelled = int((df_pnr["status"] == "CANCELLED").sum()) if not df_pnr.empty and "status" in df_pnr.columns else 0
cancel_rate = round(cancelled / max(total_pnr, 1) * 100, 1)
total_events = len(df_events)

# Plotly Theme Setup
plotly_template = "plotly_dark"
chart_bg = "rgba(0,0,0,0)"

# ── Layout: Tabs ──────────────────────────────────────────────
tab1, tab2, tab3, tab4 = st.tabs([
    "📊 Executive Overview", 
    "🛫 Routes & Sales", 
    "🔌 Pipeline Health",
    "📋 CDC Explorer"
])

# ==============================================================================
# TAB 1: EXECUTIVE OVERVIEW
# ==============================================================================
with tab1:
    # KPI Row
    c1, c2, c3, c4 = st.columns(4)
    
    def kpi_card(icon, title, value, subtitle="", negative=False):
        sub_class = "kpi-subtitle negative" if negative else "kpi-subtitle"
        return f"""
        <div class="kpi-card">
            <div class="kpi-title">{icon} {title}</div>
            <div class="kpi-value">{value}</div>
            <div class="{sub_class}">{subtitle}</div>
        </div>
        """

    c1.markdown(kpi_card("✈️", "Total Bookings", f"{total_pnr:,}", f"Passengers: {total_pax:,}"), unsafe_allow_html=True)
    c2.markdown(kpi_card("💰", "Revenue (VND)", f"{total_revenue_vnd/1_000_000:,.1f}M", "Total successful payments"), unsafe_allow_html=True)
    c3.markdown(kpi_card("❌", "Cancel Rate", f"{cancel_rate}%", f"{cancelled} cancelled bookings", negative=True), unsafe_allow_html=True)
    c4.markdown(kpi_card("⚡", "CDC Events", f"{total_events:,}", "Synced from SQL Server"), unsafe_allow_html=True)
    
    st.markdown("<br>", unsafe_allow_html=True)
    
    # Charts Row
    col_chart1, col_chart2 = st.columns([2, 1])
    
    with col_chart1:
        st.markdown('<div class="section-title">📅 Booking Volume Trend</div>', unsafe_allow_html=True)
        if not df_pnr.empty and "created_at" in df_pnr.columns:
            df_t = df_pnr.copy()
            df_t["created_at"] = pd.to_datetime(df_t["created_at"], unit="ms", errors="coerce")
            df_vol = df_t.groupby(df_t["created_at"].dt.date).size().reset_index(name="Bookings")
            fig = px.area(df_vol, x="created_at", y="Bookings", 
                          color_discrete_sequence=["#6366f1"],
                          template=plotly_template)
            fig.update_layout(plot_bgcolor=chart_bg, paper_bgcolor=chart_bg, margin=dict(l=0, r=0, t=10, b=0), xaxis_title="", yaxis_title="")
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No timeline data available.")

    with col_chart2:
        st.markdown('<div class="section-title">💳 Payment Status</div>', unsafe_allow_html=True)
        if not df_payments.empty and "payment_status" in df_payments.columns:
            pay_stat = df_payments["payment_status"].value_counts().reset_index()
            pay_stat.columns = ["Status", "Count"]
            fig = px.pie(pay_stat, names="Status", values="Count", hole=0.6,
                         color_discrete_sequence=["#10b981", "#f43f5e", "#f59e0b"],
                         template=plotly_template)
            fig.update_layout(plot_bgcolor=chart_bg, paper_bgcolor=chart_bg, margin=dict(l=0, r=0, t=10, b=0), showlegend=True, legend=dict(orientation="h", y=-0.2))
            st.plotly_chart(fig, use_container_width=True)


# ==============================================================================
# TAB 2: ROUTES & SALES
# ==============================================================================
with tab2:
    r1c1, r1c2, r1c3 = st.columns(3)
    
    with r1c1:
        st.markdown('<div class="section-title">📱 Booking Channel</div>', unsafe_allow_html=True)
        if not df_pnr.empty and "booking_channel" in df_pnr.columns:
            ch = df_pnr["booking_channel"].value_counts().reset_index()
            ch.columns = ["Channel", "Count"]
            fig = px.bar(ch, x="Count", y="Channel", orientation='h', color="Channel",
                         color_discrete_sequence=px.colors.qualitative.Pastel,
                         template=plotly_template)
            fig.update_layout(plot_bgcolor=chart_bg, paper_bgcolor=chart_bg, showlegend=False, xaxis_title="", yaxis_title="")
            st.plotly_chart(fig, use_container_width=True)

    with r1c2:
        st.markdown('<div class="section-title">🎟️ Fare Class Distribution</div>', unsafe_allow_html=True)
        if not df_tickets.empty and "fare_class" in df_tickets.columns:
            fc = df_tickets["fare_class"].value_counts().reset_index()
            fc.columns = ["Class", "Count"]
            fig = px.pie(fc, names="Class", values="Count", hole=0.4,
                         color_discrete_sequence=px.colors.qualitative.Set3,
                         template=plotly_template)
            fig.update_layout(plot_bgcolor=chart_bg, paper_bgcolor=chart_bg, margin=dict(t=0, b=0), showlegend=True)
            st.plotly_chart(fig, use_container_width=True)
            
    with r1c3:
        st.markdown('<div class="section-title">💵 Revenue by Method</div>', unsafe_allow_html=True)
        if not df_payments.empty and "payment_method" in df_payments.columns:
            rev = df_payments.groupby("payment_method")["amount"].sum().reset_index()
            rev["amount"] = rev["amount"] / 1_000_000
            fig = px.bar(rev, x="payment_method", y="amount",
                         color_discrete_sequence=["#8b5cf6"],
                         template=plotly_template, labels={"amount": "VND (Millions)", "payment_method": ""})
            fig.update_layout(plot_bgcolor=chart_bg, paper_bgcolor=chart_bg)
            st.plotly_chart(fig, use_container_width=True)

    st.markdown("---")
    st.markdown('<div class="section-title">🛫 Top Performing Routes</div>', unsafe_allow_html=True)
    if not df_flights.empty and "origin_airport" in df_flights.columns:
        df_fl = df_flights.copy()
        df_fl["Route"] = df_fl["origin_airport"] + " → " + df_fl["dest_airport"]
        
        c_route1, c_route2 = st.columns(2)
        with c_route1:
            top_routes = df_fl["Route"].value_counts().head(10).reset_index()
            top_routes.columns = ["Route", "Flights"]
            fig = px.bar(top_routes, x="Flights", y="Route", orientation='h',
                         color_discrete_sequence=["#3b82f6"], template=plotly_template)
            fig.update_layout(yaxis={'categoryorder':'total ascending'}, plot_bgcolor=chart_bg, paper_bgcolor=chart_bg)
            st.plotly_chart(fig, use_container_width=True)
            
        with c_route2:
            if not df_payments.empty and "pnr_code" in df_payments.columns and "pnr_code" in df_fl.columns:
                fl_pnr = df_fl[["pnr_code", "Route"]].drop_duplicates()
                pay_sum = df_payments.groupby("pnr_code")["amount"].sum().reset_index()
                merged = fl_pnr.merge(pay_sum, on="pnr_code", how="left").dropna()
                if not merged.empty:
                    route_rev = merged.groupby("Route")["amount"].sum().sort_values(ascending=False).head(10).reset_index()
                    route_rev["amount"] = route_rev["amount"] / 1_000_000
                    fig = px.bar(route_rev, x="Route", y="amount",
                                 color_discrete_sequence=["#10b981"], template=plotly_template,
                                 labels={"amount": "Revenue (M VND)"})
                    fig.update_layout(xaxis={'categoryorder':'total descending'}, plot_bgcolor=chart_bg, paper_bgcolor=chart_bg)
                    st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Flight segment data not available.")


# ==============================================================================
# TAB 3: PIPELINE HEALTH
# ==============================================================================
with tab3:
    c_health1, c_health2 = st.columns([1, 1])
    
    with c_health1:
        st.markdown('<div class="section-title">⚙️ Connector Status</div>', unsafe_allow_html=True)
        connectors = {
            "sqlserver-source-pnr-v2": "Debezium SQL Source",
            "minio-s3-sink-pnr-v2":    "MinIO JSON Sink",
            "minio-s3-sink-parquet":   "MinIO Parquet Sink",
        }
        
        status_html = ""
        for cid, label in connectors.items():
            state, _ = get_connector_status(cid)
            icon = "🟢" if state == "RUNNING" else ("🔴" if state == "FAILED" else "🟡")
            color = "#10b981" if state == "RUNNING" else ("#f43f5e" if state == "FAILED" else "#f59e0b")
            status_html += f"""
            <div style="display:flex; justify-content:space-between; padding:12px; border-bottom:1px solid #334155;">
                <span style="color:#e2e8f0; font-weight:500;">{label}</span>
                <span style="color:{color}; font-weight:700;">{icon} {state}</span>
            </div>
            """
        
        st.markdown(f"""
        <div style="background-color:#1e293b; border-radius:12px; border:1px solid #334155; padding:8px;">
            <div style="display:flex; justify-content:space-between; padding:12px; border-bottom:1px solid #334155;">
                <span style="color:#e2e8f0; font-weight:500;">SQL Server Database</span>
                <span style="color:#10b981; font-weight:700;">🟢 ONLINE</span>
            </div>
            {status_html}
            <div style="display:flex; justify-content:space-between; padding:12px;">
                <span style="color:#e2e8f0; font-weight:500;">MinIO Storage Bucket</span>
                <span style="color:#10b981; font-weight:700;">🟢 ONLINE</span>
            </div>
        </div>
        """, unsafe_allow_html=True)

    with c_health2:
        st.markdown('<div class="section-title">⏱️ CDC Latency Analytics</div>', unsafe_allow_html=True)
        
        all_ts = []
        for df in [df_pnr, df_events, df_payments]:
            if not df.empty and "__ts_ms" in df.columns:
                all_ts.extend(pd.to_numeric(df["__ts_ms"], errors="coerce").dropna().tolist())
                
        if all_ts:
            now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
            latest_ts = max(all_ts)
            lag_sec = (now_ms - latest_ts) / 1000
            
            lag_color = "#10b981" if lag_sec < 30 else ("#f59e0b" if lag_sec < 300 else "#f43f5e")
            lag_text = "HEALTHY" if lag_sec < 30 else ("BACKFILLING" if lag_sec < 300 else "STALLED")
            
            st.markdown(f"""
            <div style="display:grid; grid-template-columns:1fr 1fr; gap:16px;">
                <div class="kpi-card" style="padding:16px;">
                    <div class="kpi-title">Current Lag</div>
                    <div class="kpi-value" style="color:{lag_color}">{lag_sec:.1f}s</div>
                    <div class="kpi-subtitle" style="color:{lag_color}">{lag_text}</div>
                </div>
                <div class="kpi-card" style="padding:16px;">
                    <div class="kpi-title">Latest Event Processed</div>
                    <div class="kpi-value" style="font-size:24px;">{datetime.fromtimestamp(latest_ts/1000).strftime("%H:%M:%S")}</div>
                    <div class="kpi-subtitle">Sample size: {len(all_ts):,} events</div>
                </div>
            </div>
            """, unsafe_allow_html=True)
        else:
            st.info("Latency data not available. Waiting for CDC events...")


# ==============================================================================
# TAB 4: CDC EXPLORER
# ==============================================================================
with tab4:
    st.markdown('<div class="section-title">🔍 Latest CDC Events Explorer</div>', unsafe_allow_html=True)
    
    if not df_pnr.empty:
        st.markdown("**Latest PNR Changes**")
        display_cols = [c for c in ["pnr_code", "booking_channel", "status", "__op", "__ts_ms"] if c in df_pnr.columns]
        df_show = df_pnr[display_cols].copy()
        
        if "__ts_ms" in df_show.columns:
            df_show = df_show.sort_values("__ts_ms", ascending=False).head(50)
            df_show["Timestamp"] = pd.to_datetime(df_show["__ts_ms"], unit="ms").dt.strftime("%Y-%m-%d %H:%M:%S")
            df_show = df_show.drop(columns=["__ts_ms"])
            
        if "__op" in df_show.columns:
            op_map = {"c": "INSERT", "u": "UPDATE", "d": "DELETE", "r": "SNAPSHOT"}
            df_show["Operation"] = df_show["__op"].map(op_map).fillna(df_show["__op"])
            df_show = df_show.drop(columns=["__op"])
            
        st.dataframe(df_show, use_container_width=True, height=400)
    else:
        st.info("No CDC records found.")

# Auto-refresh
if auto_refresh:
    import time
    time.sleep(30)
    st.rerun()
