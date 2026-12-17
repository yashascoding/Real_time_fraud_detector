from __future__ import annotations

import os
from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo import MongoClient


st.set_page_config(
    page_title="Fraud Operations",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
    .stApp {
        background:
          radial-gradient(ellipse at 12% 0%, rgba(15, 118, 110, .18), transparent 34%),
          #08111f;
    }
    [data-testid="stHeader"] { background: rgba(8, 17, 31, .78); }
    .block-container { max-width: 1600px; padding-top: 1.6rem; padding-bottom: 3rem; }
    [data-testid="stMetric"] {
        background: linear-gradient(145deg, rgba(18, 34, 54, .96), rgba(13, 25, 42, .96));
        border: 1px solid rgba(148, 163, 184, .15);
        border-radius: 14px;
        padding: 16px 18px;
    }
    [data-testid="stMetricLabel"] { color: #9fb1c8; }
    [data-testid="stMetricValue"] { color: #f1f5f9; }
    .hero {
        border: 1px solid rgba(45, 212, 191, .22);
        border-radius: 18px;
        padding: 22px 26px;
        margin: 0 0 18px 0;
        background: linear-gradient(112deg, rgba(13, 38, 55, .98), rgba(15, 27, 46, .95) 62%, rgba(39, 25, 42, .92));
    }
    .hero-kicker { color: #5eead4; font-size: .76rem; font-weight: 700; letter-spacing: .14em; text-transform: uppercase; }
    .hero-title { color: #f8fafc; font-size: 2rem; font-weight: 750; margin: 5px 0 3px; }
    .hero-subtitle { color: #b6c5d8; font-size: .96rem; margin: 0; }
    .live-dot { color: #34d399; font-weight: 700; }
    div[data-testid="stPlotlyChart"] { border: 1px solid rgba(148, 163, 184, .12); border-radius: 14px; padding: 6px; }
    </style>
    """,
    unsafe_allow_html=True,
)


def check_login() -> None:
    username_expected = os.getenv("DASHBOARD_USERNAME")
    password_expected = os.getenv("DASHBOARD_PASSWORD")
    if not (username_expected and password_expected):
        return
    if "authenticated" not in st.session_state:
        st.session_state.authenticated = False
    if st.session_state.authenticated:
        return

    st.title("Fraud Operations Sign In")
    with st.form("login"):
        username = st.text_input("Username")
        password = st.text_input("Password", type="password")
        submitted = st.form_submit_button("Sign in", type="primary")
    if submitted:
        if username == username_expected and password == password_expected:
            st.session_state.authenticated = True
            st.rerun()
        else:
            st.error("Invalid username or password")
    st.stop()


@st.cache_resource
def get_mongo_client(uri: str) -> MongoClient:
    return MongoClient(uri, serverSelectionTimeoutMS=2500, connectTimeoutMS=2500)


def fetch_alerts(limit: int) -> tuple[pd.DataFrame, str | None]:
    uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    try:
        client = get_mongo_client(uri)
        client.admin.command("ping")
        docs = list(
            client.fraud.alerts.find({}, {"_id": 0})
            .sort("ingested_at", -1)
            .limit(limit)
        )
    except Exception as error:
        return pd.DataFrame(), str(error)

    if not docs:
        return pd.DataFrame(), None

    frame = pd.DataFrame(docs)
    for column in ("risk_score", "amount"):
        if column in frame:
            frame[column] = pd.to_numeric(frame[column], errors="coerce")
    if "ingested_at" in frame:
        frame["ingested_at"] = pd.to_datetime(frame["ingested_at"], utc=True, errors="coerce")
    else:
        frame["ingested_at"] = pd.to_datetime(
            frame.get("timestamp"), utc=True, errors="coerce"
        )
    return frame, None


check_login()

st.markdown(
    """
    <section class="hero">
      <div class="hero-kicker">Real-time risk monitoring</div>
      <div class="hero-title">Fraud Operations Center</div>
      <p class="hero-subtitle">Kafka → Spark Structured Streaming → MongoDB
      <span class="live-dot">&nbsp; • LIVE</span></p>
    </section>
    """,
    unsafe_allow_html=True,
)

with st.container(border=True):
    st.markdown("### Alert controls")
    filter_left, filter_middle, filter_right = st.columns([1.25, 1, 1.6])
    with filter_left:
        risk_levels = st.multiselect(
            "Risk level",
            ["High Risk", "Suspicious"],
            default=["High Risk", "Suspicious"],
        )
    with filter_middle:
        minimum_score = st.slider("Minimum risk score", 0.0, 1.0, 0.35, 0.05)
    with filter_right:
        search_text = st.text_input(
            "Find account or transaction",
            placeholder="e.g. A0012 or T00012345",
        )
    load_left, load_right = st.columns([1, 2])
    with load_left:
        alert_limit = st.selectbox("Recent alerts to load", [100, 250, 500, 1000, 2000], index=2)
    with load_right:
        st.button("Refresh alerts", type="primary", help="Reload the latest alerts from MongoDB.")
    st.caption(
        "Filters change the dashboard view only; they do not edit MongoDB records or rescore transactions. "
        "MongoDB stores Suspicious and High Risk alerts, not Legitimate transactions."
    )


def render_dashboard() -> None:
    frame, error = fetch_alerts(alert_limit)
    refreshed_at = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")

    if error:
        st.error(f"MongoDB is unavailable: {error}")
        st.info("Start the Docker services and refresh this page once MongoDB is healthy.")
        return

    if frame.empty:
        st.info("No stored alerts yet. Send transactions through the Kafka producer to populate this view.")
        st.caption(f"MongoDB connected · refreshed {refreshed_at}")
        return

    view = frame.copy()
    view["risk_score"] = view.get("risk_score", pd.Series(0.0, index=view.index)).fillna(0.0)
    view["risk_level"] = view.get("risk_level", pd.Series("Unknown", index=view.index)).fillna("Unknown")
    filtered = view[view["risk_level"].isin(risk_levels)]
    filtered = filtered[filtered["risk_score"] >= minimum_score]
    if search_text.strip():
        query = search_text.strip().casefold()
        account_match = filtered.get("account_id", pd.Series("", index=filtered.index)).astype(str).str.casefold().str.contains(query, na=False)
        txn_match = filtered.get("txn_id", pd.Series("", index=filtered.index)).astype(str).str.casefold().str.contains(query, na=False)
        filtered = filtered[account_match | txn_match]

    total = len(filtered)
    high_count = int((filtered["risk_level"] == "High Risk").sum())
    suspicious_count = int((filtered["risk_level"] == "Suspicious").sum())
    critical_count = int((filtered["risk_score"] >= 0.9).sum())
    avg_score = float(filtered["risk_score"].mean()) if total else 0.0

    st.caption(f"MongoDB connected · showing up to {alert_limit:,} recent alerts · refreshed {refreshed_at}")
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Alerts matching filters", f"{total:,}", help="Count in the current dashboard view; MongoDB data is unchanged.")
    m2.metric("High Risk in view", f"{high_count:,}")
    m3.metric("Suspicious in view", f"{suspicious_count:,}")
    m4.metric("Average risk score", f"{avg_score:.1%}", help=f"{critical_count:,} stored alerts have a score of 0.90 or higher.")

    overview_tab, queue_tab, scoring_tab = st.tabs(["Overview", "Alert queue", "How scoring works"])
    colors = {"Suspicious": "#fbbf24", "High Risk": "#fb7185", "Legitimate": "#34d399"}

    with overview_tab:
        if filtered.empty:
            st.info("No alerts match the current sidebar filters.")

        left, right = st.columns([1.45, 1])
        with left:
            st.subheader("Alert activity")
            trend_source = filtered.dropna(subset=["ingested_at"])
            if trend_source.empty:
                st.info("Alert timestamps are not available for the trend chart.")
            else:
                trend = (
                    trend_source.groupby(
                        ["risk_level", pd.Grouper(key="ingested_at", freq="5min")]
                    )
                    .size()
                    .reset_index(name="Alerts")
                )
                fig = px.bar(
                    trend,
                    x="ingested_at",
                    y="Alerts",
                    color="risk_level",
                    color_discrete_map=colors,
                    barmode="stack",
                    template="plotly_dark",
                )
                fig.update_layout(
                    height=330,
                    margin=dict(l=12, r=12, t=24, b=8),
                    legend_title_text="Risk level",
                    xaxis_title="Received (5-minute intervals)",
                    yaxis_title="Alerts",
                    paper_bgcolor="rgba(0,0,0,0)",
                    plot_bgcolor="rgba(0,0,0,0)",
                )
                st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})

        with right:
            st.subheader("Risk mix")
            summary = (
                filtered[filtered["risk_level"].isin(["Suspicious", "High Risk"])]
                .groupby("risk_level")
                .size()
                .reindex(["High Risk", "Suspicious"], fill_value=0)
                .rename("Alerts")
                .rename_axis("Risk level")
                .reset_index()
            )
            if summary["Alerts"].sum() == 0:
                st.info("No risk alerts match the current filters.")
            else:
                fig = px.pie(
                    summary,
                    names="Risk level",
                    values="Alerts",
                    hole=0.68,
                    color="Risk level",
                    color_discrete_map=colors,
                    template="plotly_dark",
                )
                fig.update_traces(textposition="outside", textinfo="label+percent", hole=0.68)
                fig.add_annotation(
                    text=f"{int(summary['Alerts'].sum()):,}<br><span style='font-size:12px'>alerts</span>",
                    x=0.5,
                    y=0.5,
                    showarrow=False,
                    font=dict(size=21, color="#f8fafc"),
                )
                fig.update_layout(
                    height=330,
                    margin=dict(l=12, r=12, t=24, b=8),
                    showlegend=False,
                    paper_bgcolor="rgba(0,0,0,0)",
                    plot_bgcolor="rgba(0,0,0,0)",
                )
                st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})

        left, right = st.columns(2)
        with left:
            st.subheader("Accounts with the most alerts")
            if "account_id" in filtered:
                if filtered.empty:
                    st.info("No accounts match the current filters.")
                else:
                    accounts = (
                        filtered.groupby("account_id", dropna=False)
                        .agg(alerts=("txn_id", "count"), max_score=("risk_score", "max"))
                        .nlargest(10, "alerts")
                        .sort_values("alerts")
                        .reset_index()
                    )
                    fig = px.bar(
                        accounts,
                        x="alerts",
                        y="account_id",
                        orientation="h",
                        color="max_score",
                        color_continuous_scale="OrRd",
                        template="plotly_dark",
                        labels={"alerts": "Stored alerts", "account_id": "Account", "max_score": "Max risk score"},
                    )
                    fig.update_layout(
                        height=340,
                        margin=dict(l=12, r=12, t=20, b=8),
                        coloraxis_colorbar=dict(tickformat=".0%"),
                        paper_bgcolor="rgba(0,0,0,0)",
                        plot_bgcolor="rgba(0,0,0,0)",
                    )
                    st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            else:
                st.info("Account IDs are not present in these alert records.")

        with right:
            st.subheader("Risk score distribution")
            if filtered.empty:
                st.info("No risk scores match the current filters.")
            else:
                fig = px.histogram(
                    filtered,
                    x="risk_score",
                    color="risk_level",
                    nbins=18,
                    barmode="overlay",
                    opacity=0.82,
                    color_discrete_map=colors,
                    template="plotly_dark",
                )
                fig.update_layout(
                    height=340,
                    margin=dict(l=12, r=12, t=20, b=8),
                    xaxis=dict(title="Combined risk score", tickformat=".0%", range=[0, 1]),
                    yaxis_title="Transactions",
                    legend_title_text="Risk level",
                    paper_bgcolor="rgba(0,0,0,0)",
                    plot_bgcolor="rgba(0,0,0,0)",
                )
                for threshold, label in ((0.35, "Suspicious threshold"), (0.75, "High Risk threshold")):
                    fig.add_vline(x=threshold, line_dash="dot", line_color="#cbd5e1", opacity=0.6)
                    fig.add_annotation(x=threshold, y=1, yref="paper", text=label, showarrow=False, yshift=10, font=dict(size=10, color="#cbd5e1"))
                st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})

    with queue_tab:
        st.subheader("Latest matching alerts")
        st.caption(f"{len(filtered):,} alerts match the current filters.")
        if filtered.empty:
            st.info("No alerts match the current sidebar filters.")
        else:
            st.markdown("#### Latest alert by risk level")
            high_column, suspicious_column = st.columns(2)
            for risk_level, target_column in (
                ("High Risk", high_column),
                ("Suspicious", suspicious_column),
            ):
                matching_level = filtered[filtered["risk_level"] == risk_level]
                if "ingested_at" in matching_level:
                    matching_level = matching_level.sort_values("ingested_at", ascending=False)
                with target_column:
                    with st.container(border=True):
                        st.markdown(f"##### {risk_level}")
                        if matching_level.empty:
                            st.info("No matching alert for this level.")
                        else:
                            latest = matching_level.iloc[0]
                            st.metric("Risk score", f"{float(latest['risk_score']):.1%}")
                            st.write(
                                f"**Transaction:** {latest.get('txn_id', '—')}  \n"
                                f"**Account:** {latest.get('account_id', '—')}"
                            )
                            amount = latest.get("amount")
                            if pd.notna(amount):
                                currency = latest.get("currency", "")
                                st.write(f"**Amount:** {currency} {float(amount):,.2f}".strip())
                            if pd.notna(latest.get("ingested_at")):
                                st.caption(
                                    "Received "
                                    + latest["ingested_at"].strftime("%Y-%m-%d %H:%M:%S UTC")
                                )
                            rules = latest.get("triggered_rules", [])
                            if isinstance(rules, (list, tuple)) and rules:
                                st.caption("Triggered rules: " + ", ".join(map(str, rules)))

            table_source = filtered.copy()

            def format_location(row: pd.Series) -> str:
                place = []
                for field in ("city", "ip_country", "country"):
                    value = row.get(field)
                    if value is not None and not pd.isna(value) and str(value).strip():
                        label = str(value).strip()
                        if label not in place:
                            place.append(label)
                latitude, longitude = row.get("lat"), row.get("lon")
                if pd.notna(latitude) and pd.notna(longitude):
                    place.append(f"{float(latitude):.4f}, {float(longitude):.4f}")
                return " · ".join(place) if place else "—"

            table_source["location"] = table_source.apply(format_location, axis=1)
            columns = [
                (column, label) for column, label in (
                    ("ingested_at", "Received (UTC)"),
                    ("txn_id", "Transaction"),
                    ("account_id", "Account"),
                    ("risk_level", "Risk level"),
                    ("risk_score", "Final score"),
                    ("ml_score", "ML score"),
                    ("anomaly_score", "Anomaly score"),
                    ("rule_score", "Rule score"),
                    ("amount", "Amount"),
                    ("currency", "Currency"),
                    ("merchant_id", "Merchant"),
                    ("location", "Location"),
                    ("device_id", "Device"),
                    ("is_new_device", "New device"),
                    ("failed_logins", "Failed logins"),
                    ("ip_reputation", "IP reputation"),
                    ("vpn_flag", "VPN"),
                    ("blacklisted_ip", "Blacklisted IP"),
                    ("txn_count_60m", "Transactions / 60m"),
                    ("triggered_rules", "Risk triggers"),
                ) if column in table_source.columns
            ]
            table = table_source[[column for column, _ in columns]].copy()
            if "ingested_at" in table:
                table["ingested_at"] = table["ingested_at"].dt.strftime("%Y-%m-%d %H:%M:%S UTC")
            percent_columns = ("risk_score", "ml_score", "anomaly_score", "rule_score", "ip_reputation")
            for column in percent_columns:
                if column in table:
                    table[column] = table[column].map(
                        lambda score: f"{score:.1%}" if pd.notna(score) else "—"
                    )
            if "amount" in table:
                table["amount"] = table["amount"].map(
                    lambda amount: f"{amount:,.2f}" if pd.notna(amount) else "—"
                )
            for column in ("is_new_device", "vpn_flag", "blacklisted_ip"):
                if column in table:
                    table[column] = table[column].map(
                        lambda value: "Yes" if value is True else "No" if value is False else "—"
                    )
            if "triggered_rules" in table:
                table["triggered_rules"] = table["triggered_rules"].map(
                    lambda rules: ", ".join(map(str, rules))
                    if isinstance(rules, (list, tuple)) and rules
                    else "—"
                )
            table.rename(columns=dict(columns), inplace=True)
            st.dataframe(table, use_container_width=True, hide_index=True, height=520)
            csv_data = table.to_csv(index=False).encode("utf-8")
            st.download_button(
                "Download filtered alerts as CSV",
                data=csv_data,
                file_name="fraud-alerts.csv",
                mime="text/csv",
                type="primary",
            )

    with scoring_tab:
        st.subheader("How a transaction gets its risk level")
        st.markdown(
            "The final score combines the trained fraud probability, anomaly score, and triggered rule score."
        )
        st.latex(r"\text{Risk score} = 0.55\,\text{ML} + 0.20\,\text{Anomaly} + 0.25\,\text{Rules}")
        policy_left, policy_middle, policy_right = st.columns(3)
        policy_left.metric("Legitimate", "Below 35%")
        policy_middle.metric("Suspicious", "35%–75%")
        policy_right.metric("High Risk", "Above 75%")
        st.info(
            "The machine-learning component uses the trained Random Forest model. "
            "The pipeline also uses an Isolation Forest anomaly score and rule checks. "
            "The dashboard lists alerts only; Legitimate transactions are stored in HDFS, not the MongoDB alert queue."
        )


render_dashboard()
