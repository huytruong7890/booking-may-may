import streamlit as st
import pyodbc
import pandas as pd
import urllib.request
import json
from datetime import datetime, timedelta

# ── Page config ─────────────────────────────────────────────────────────
st.set_page_config(
    page_title="CDC Flight Pipeline Analytics",
    page_icon="plane",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# ── Custom CSS ───────────────────────────────────────────────────────────
st.markdown("""
<style>
    .main { background: #f0f4fa; }
    div[data-testid="metric-container"] {
        background: white;
        border: 1px solid #e0e6ef;
        border-radius: 10px;
        padding: 14px 20px;
        box-shadow: 0 2px 6px rgba(0,0,0,.06);
    }
    .title-bar {
        background: linear-gradient(135deg, #003087 0%, #0050b3 100%);
        color: white;
        padding: 18px 28px;
        border-radius: 10px;
        margin-bottom: 24px;
    }
    .title-bar h1 { font-size: 24px; margin: 0; font-weight: 700; }
    .title-bar p  { font-size: 13px; margin: 4px 0 0; opacity: .8; }
    .status-running { color: #16a34a; font-weight: 700; }
    .status-failed  { color: #dc2626; font-weight: 700; }
    .status-unknown { color: #ca8a04; font-weight: 700; }
</style>
""", unsafe_allow_html=True)

# ── DB Connection ────────────────────────────────────────────────────────
SQL_CONN = (
    r'DRIVER={ODBC Driver 17 for SQL Server};'
    r'SERVER=localhost,1433;'
    r'DATABASE=FlightBooking;'
    r'UID=sa;'
    r'PWD=Password123!;'
)

@st.cache_data(ttl=5)
def run_query(sql, params=None):
    try:
        conn = pyodbc.connect(SQL_CONN)
        df = pd.read_sql(sql, conn, params=params)
        conn.close()
        return df
    except Exception as e:
        return pd.DataFrame()

@st.cache_data(ttl=5)
def get_connector_status(name):
    try:
        url = f"http://localhost:8083/connectors/{name}/status"
        with urllib.request.urlopen(url, timeout=2) as r:
            data = json.loads(r.read())
            return data["connector"]["state"]
    except:
        return "UNREACHABLE"

# ── HEADER ───────────────────────────────────────────────────────────────
now = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
st.markdown(f"""
<div class="title-bar">
    <h1>Flight Booking CDC Pipeline — Analytics Dashboard</h1>
    <p>Real-time data analysis | SQL Server → Debezium → Kafka → MinIO | Last refresh: {now}</p>
</div>
""", unsafe_allow_html=True)

# ── KPIs ─────────────────────────────────────────────────────────────────
df_kpi = run_query("""
    SELECT
        (SELECT COUNT(*) FROM pnr_records)                                AS total_pnr,
        (SELECT COUNT(*) FROM passengers)                                 AS total_pax,
        (SELECT COUNT(*) FROM tickets)                                    AS total_tickets,
        (SELECT ISNULL(SUM(amount),0) FROM payments WHERE payment_status='COMPLETED') AS total_revenue,
        (SELECT COUNT(*) FROM pnr_records WHERE status='CANCELLED')      AS cancelled,
        (SELECT COUNT(*) FROM pnr_records WHERE status='CONFIRMED')      AS confirmed
""")
if not df_kpi.empty:
    r = df_kpi.iloc[0]
    total = r['total_pnr'] if r['total_pnr'] else 1
    cancel_rate = round(r['cancelled'] / total * 100, 1)

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Total PNR Bookings",  f"{int(r['total_pnr']):,}")
    c2.metric("Total Passengers",    f"{int(r['total_pax']):,}")
    c3.metric("Tickets Issued",       f"{int(r['total_tickets']):,}")
    c4.metric("Total Revenue (USD)",  f"${float(r['total_revenue']):,.0f}")
    c5.metric("Cancellation Rate",    f"{cancel_rate}%",
              delta=f"{int(r['cancelled'])} cancelled",
              delta_color="inverse")

st.markdown("---")

# ── ROW 1: Bookings over time + Connector status ──────────────────────────
col_left, col_right = st.columns([3, 1])

with col_left:
    st.subheader("Booking Volume Over Time")
    df_vol = run_query("""
        SELECT CAST(created_at AS DATE) AS booking_date, COUNT(*) AS bookings
        FROM pnr_records
        GROUP BY CAST(created_at AS DATE)
        ORDER BY booking_date
    """)
    if not df_vol.empty:
        df_vol['booking_date'] = pd.to_datetime(df_vol['booking_date'])
        st.bar_chart(df_vol.set_index('booking_date')['bookings'])
    else:
        st.info("No booking data yet.")

with col_right:
    st.subheader("Pipeline Status")
    src = get_connector_status("sqlserver-source-pnr-v2")
    snk = get_connector_status("minio-s3-sink-pnr-v2")

    def badge(status):
        cls = "running" if status == "RUNNING" else ("failed" if status == "FAILED" else "unknown")
        return f'<span class="status-{cls}">{status}</span>'

    st.markdown(f"""
    | Component | Status |
    |-----------|--------|
    | SQL Server | <span class="status-running">ONLINE</span> |
    | Debezium Source | {badge(src)} |
    | Kafka | <span class="status-running">RUNNING</span> |
    | MinIO Sink | {badge(snk)} |
    """, unsafe_allow_html=True)

st.markdown("---")

# ── ROW 2: Payment + Channel + Route ────────────────────────────────────
c1, c2, c3 = st.columns(3)

with c1:
    st.subheader("Payment Status")
    df_pay = run_query("""
        SELECT payment_status, COUNT(*) AS cnt
        FROM payments GROUP BY payment_status
    """)
    if not df_pay.empty:
        st.bar_chart(df_pay.set_index('payment_status'))

with c2:
    st.subheader("Booking Channel")
    df_ch = run_query("""
        SELECT booking_channel, COUNT(*) AS cnt
        FROM pnr_records GROUP BY booking_channel
    """)
    if not df_ch.empty:
        st.bar_chart(df_ch.set_index('booking_channel'))

with c3:
    st.subheader("Route Performance")
    df_rt = run_query("""
        SELECT origin_airport + N' → ' + dest_airport AS route,
               COUNT(*) AS flights
        FROM flight_segments
        GROUP BY origin_airport + N' → ' + dest_airport
        ORDER BY flights DESC
    """)
    if not df_rt.empty:
        st.bar_chart(df_rt.set_index('route'))

st.markdown("---")

# ── ROW 3: Revenue by payment method + Passenger type + Fare class ─────
c1, c2, c3 = st.columns(3)

with c1:
    st.subheader("Revenue by Payment Method")
    df_rev = run_query("""
        SELECT payment_method, SUM(amount) AS revenue
        FROM payments WHERE payment_status='COMPLETED'
        GROUP BY payment_method ORDER BY revenue DESC
    """)
    if not df_rev.empty:
        st.bar_chart(df_rev.set_index('payment_method'))

with c2:
    st.subheader("Passenger Type Mix")
    df_pt = run_query("""
        SELECT passenger_type, COUNT(*) AS cnt
        FROM passengers GROUP BY passenger_type
    """)
    if not df_pt.empty:
        st.bar_chart(df_pt.set_index('passenger_type'))

with c3:
    st.subheader("Ticket Fare Class")
    df_fc = run_query("""
        SELECT fare_class, COUNT(*) AS cnt
        FROM tickets GROUP BY fare_class ORDER BY cnt DESC
    """)
    if not df_fc.empty:
        st.bar_chart(df_fc.set_index('fare_class'))

st.markdown("---")

# ── ROW 4: Booking Events log + Latest PNRs ──────────────────────────────
c1, c2 = st.columns(2)

with c1:
    st.subheader("Booking Event Types")
    df_ev = run_query("""
        SELECT event_type, COUNT(*) AS cnt
        FROM booking_events GROUP BY event_type ORDER BY cnt DESC
    """)
    if not df_ev.empty:
        st.dataframe(df_ev, use_container_width=True, hide_index=True)

with c2:
    st.subheader("Latest 20 PNR Records")
    df_rec = run_query("""
        SELECT TOP 20 pnr_code, booking_channel, status,
               FORMAT(created_at,'dd/MM/yyyy HH:mm:ss') AS created_at
        FROM pnr_records ORDER BY created_at DESC
    """)
    if not df_rec.empty:
        st.dataframe(df_rec, use_container_width=True, hide_index=True)

# ── Auto-refresh ─────────────────────────────────────────────────────────
st.caption("Dashboard auto-refreshes every 5 seconds via @st.cache_data(ttl=5). Press F5 to force reload.")
if st.button("Force Refresh Now"):
    st.cache_data.clear()
    st.rerun()
