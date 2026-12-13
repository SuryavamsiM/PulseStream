import time
import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

st.set_page_config(page_title="PulseStream Live Analytics", layout="wide")
st.title("PulseStream — Real-Time Clickstream & Cart Abandonment Monitor")

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "pulsestream",
    "user": "admin",
    "password": "password123"
}

def fetch_data():
    conn = psycopg2.connect(**DB_CONFIG)
    sessions_df = pd.read_sql("SELECT * FROM session_metrics ORDER BY updated_at DESC LIMIT 200;", conn)
    alerts_df = pd.read_sql("SELECT * FROM promo_alerts ORDER BY triggered_at DESC LIMIT 20;", conn)
    conn.close()
    return sessions_df, alerts_df

placeholder = st.empty()

while True:
    try:
        sessions_df, alerts_df = fetch_data()
        with placeholder.container():
            active_count = len(sessions_df[sessions_df["status"].isin(["ACTIVE", "AT_RISK"])])
            at_risk_df = sessions_df[sessions_df["status"] == "AT_RISK"]
            revenue_at_risk = at_risk_df["cart_value"].sum()
            converted_count = len(sessions_df[sessions_df["status"] == "CONVERTED"])

            col1, col2, col3, col4 = st.columns(4)
            col1.metric("Active Sessions", active_count)
            col2.metric("High-Risk Carts", len(at_risk_df))
            col3.metric("Revenue at Risk", f"₹{revenue_at_risk:,.2f}")
            col4.metric("Completed Checkouts", converted_count)

            left, right = st.columns([3, 2])
            with left:
                st.subheader("Revenue at Risk by Category")
                if not at_risk_df.empty:
                    cat_chart = at_risk_df.groupby("category", as_index=False)["cart_value"].sum()
                    fig = px.bar(cat_chart, x="category", y="cart_value", color="category", labels={"cart_value": "₹ At Risk"})
                    st.plotly_chart(fig, use_container_width=True)
                else:
                    st.info("Waiting for high-risk cart events...")

            with right:
                st.subheader("Live Automated Promo Triggers")
                st.dataframe(alerts_df[["session_id", "user_id", "cart_value", "abandonment_prob", "promo_code"]], use_container_width=True)

            st.subheader("Live Session Stream")
            st.dataframe(sessions_df.head(15), use_container_width=True)

    except Exception as e:
        st.error(f"Waiting for database connection: {e}")

    time.sleep(2)