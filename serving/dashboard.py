import os

import clickhouse_connect
import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(page_title="Wikipedia Attention Observatory", layout="wide")

CH_HOST = os.getenv("CH_HOST", "clickhouse")
CH_PORT = int(os.getenv("CH_PORT", "8123"))
CH_USER = os.getenv("CH_USER", "wiki_obs")
CH_PASSWORD = os.getenv("CH_PASSWORD", "")
CH_DB = os.getenv("CH_DB", "wiki_obs")


def _new_client():
    """Create a short-lived ClickHouse HTTP client safe for concurrent Streamlit sessions."""
    return clickhouse_connect.get_client(
        host=CH_HOST,
        port=CH_PORT,
        username=CH_USER,
        password=CH_PASSWORD,
        database=CH_DB,
    )


def _query_df(sql: str, parameters: dict | None = None) -> pd.DataFrame:
    client = _new_client()
    try:
        return client.query_df(sql, parameters=parameters or {})
    finally:
        client.close()


@st.cache_data(ttl=30)
def get_publish_version() -> str:
    """Return latest committed publication run_id for automatic query-cache invalidation."""
    try:
        df = _query_df(
            f"""
            SELECT run_id
            FROM {CH_DB}.publication_log
            WHERE status = 'COMMITTED'
            ORDER BY published_at DESC
            LIMIT 1
            """
        )
        if not df.empty:
            return str(df.iloc[0]["run_id"])
    except Exception:
        pass
    return "unversioned"


@st.cache_data(ttl=300)
def load_available_dates(publish_version: str) -> list[str]:
    _ = publish_version
    df = _query_df(
        f"""
        SELECT DISTINCT event_date
        FROM {CH_DB}.daily_traffic_summary
        ORDER BY event_date DESC
        """
    )
    if df.empty:
        return []
    return pd.to_datetime(df["event_date"]).dt.strftime("%Y-%m-%d").tolist()


@st.cache_data(ttl=300)
def load_daily_summary(publish_version: str, selected_date: str, window_days: int) -> pd.DataFrame:
    _ = publish_version
    return _query_df(
        f"""
        SELECT
            event_date,
            language,
            sum(total_views) AS total_views,
            sum(desktop_views) AS desktop_views,
            sum(mobile_views) AS mobile_views,
            sum(page_count) AS page_count
        FROM {CH_DB}.daily_traffic_summary
        WHERE event_date BETWEEN dateSub(DAY, %(window_days)s, toDate(%(selected_date)s))
                             AND toDate(%(selected_date)s)
        GROUP BY event_date, language
        ORDER BY event_date ASC, language ASC
        """,
        parameters={"selected_date": selected_date, "window_days": window_days},
    )


@st.cache_data(ttl=300)
def load_hourly_summary(publish_version: str, selected_date: str) -> pd.DataFrame:
    _ = publish_version
    return _query_df(
        f"""
        SELECT event_hour, language, total_views, desktop_views, mobile_views, page_count
        FROM {CH_DB}.gold_hourly_traffic_summary
        WHERE event_date = toDate(%(selected_date)s)
        ORDER BY event_hour ASC, language ASC
        """,
        parameters={"selected_date": selected_date},
    )


@st.cache_data(ttl=300)
def load_top_pages(publish_version: str, selected_lang: str, selected_date: str, top_n: int) -> pd.DataFrame:
    _ = publish_version
    return _query_df(
        f"""
        SELECT daily_rank, page_title, total_views, desktop_views, mobile_views, peak_hourly_views
        FROM {CH_DB}.gold_pageviews_daily
        WHERE language = %(lang)s AND event_date = toDate(%(selected_date)s)
        ORDER BY daily_rank ASC
        LIMIT %(top_n)s
        """,
        parameters={"lang": selected_lang, "selected_date": selected_date, "top_n": int(top_n)},
    )


@st.cache_data(ttl=300)
def load_long_tail(publish_version: str, selected_lang: str, selected_date: str) -> pd.DataFrame:
    _ = publish_version
    return _query_df(
        f"""
        SELECT
            multiIf(
                total_views < 10, '1-9',
                total_views < 100, '10-99',
                total_views < 1000, '100-999',
                total_views < 10000, '1k-10k',
                '10k+'
            ) AS view_bucket,
            count() AS page_count,
            sum(total_views) AS bucket_views
        FROM {CH_DB}.gold_pageviews_daily
        WHERE language = %(lang)s AND event_date = toDate(%(selected_date)s)
        GROUP BY view_bucket
        """,
        parameters={"lang": selected_lang, "selected_date": selected_date},
    )


@st.cache_data(ttl=300)
def load_available_hours(publish_version: str, selected_lang: str, selected_date: str) -> list[str]:
    _ = publish_version
    df = _query_df(
        f"""
        SELECT DISTINCT event_hour
        FROM {CH_DB}.gold_pageviews_hourly_top
        WHERE language = %(lang)s AND event_date = toDate(%(selected_date)s)
        ORDER BY event_hour ASC
        """,
        parameters={"lang": selected_lang, "selected_date": selected_date},
    )
    if df.empty:
        return []
    return pd.to_datetime(df["event_hour"]).dt.strftime("%Y-%m-%d %H:%M:%S").tolist()


@st.cache_data(ttl=300)
def load_hourly_top(
    publish_version: str, selected_lang: str, selected_date: str, selected_hour: str, top_n: int
) -> pd.DataFrame:
    _ = publish_version
    return _query_df(
        f"""
        SELECT hourly_rank, page_title, hourly_views, desktop_views, mobile_views
        FROM {CH_DB}.gold_pageviews_hourly_top
        WHERE language = %(lang)s
          AND event_date = toDate(%(selected_date)s)
          AND event_hour = parseDateTimeBestEffort(%(selected_hour)s, 'UTC')
        ORDER BY hourly_rank ASC
        LIMIT %(top_n)s
        """,
        parameters={
            "lang": selected_lang,
            "selected_date": selected_date,
            "selected_hour": selected_hour,
            "top_n": int(top_n),
        },
    )


@st.cache_data(ttl=300)
def load_attention_bursts(publish_version: str, selected_lang: str, selected_date: str) -> pd.DataFrame:
    _ = publish_version
    return _query_df(
        f"""
        SELECT
            event_hour,
            page_title,
            hourly_views,
            round(baseline_mean, 1) AS baseline_mean,
            round(z_score, 2) AS z_score,
            round(growth_ratio, 2) AS growth_ratio,
            burst_duration_hours,
            burst_active_hours,
            episode_count,
            attention_type
        FROM {CH_DB}.gold_attention_bursts
        WHERE language = %(lang)s AND event_date = toDate(%(selected_date)s)
        ORDER BY z_score DESC, event_hour DESC
        LIMIT 100
        """,
        parameters={"lang": selected_lang, "selected_date": selected_date},
    )


publish_version = get_publish_version()
st.title("Wikipedia Attention Observatory")
st.caption(f"Published version: `{publish_version}`")

available_dates = load_available_dates(publish_version)
if not available_dates:
    st.warning("No data loaded in ClickHouse yet. Run `make serving-load` first.")
    st.stop()

with st.sidebar:
    st.header("Filters")
    selected_date = st.selectbox("UTC Date", available_dates, index=0)
    selected_lang = st.selectbox("Language Edition", ["en", "vi"], index=0)
    top_n = st.slider("Top N Pages", min_value=5, max_value=50, value=20)
    history_window = st.selectbox("Trend Window (Days)", [14, 30, 90, 365], index=1)

# Section 1: Cross-language traffic overview (explicitly staged summary table)
st.subheader("1. Cross-Language Traffic Overview")
summary_df = load_daily_summary(publish_version, selected_date, history_window)
today_summary = summary_df[
    pd.to_datetime(summary_df["event_date"]).dt.strftime("%Y-%m-%d") == selected_date
]
cols = st.columns(max(len(today_summary), 1))
for col, (_, row) in zip(cols, today_summary.iterrows()):
    mobile_share = (row["mobile_views"] / max(row["total_views"], 1)) * 100.0
    col.metric(
        label=f"{row['language'].upper()} Views ({selected_date})",
        value=f"{int(row['total_views']):,}",
        delta=f"Mobile: {mobile_share:.1f}% | Pages: {int(row['page_count']):,}",
    )

if len(summary_df["event_date"].unique()) > 1:
    trend_col, dow_col = st.columns(2)
    with trend_col:
        fig_trend = px.line(
            summary_df,
            x="event_date",
            y="total_views",
            color="language",
            markers=True,
            title=f"Daily Total Views by Language (Last {history_window} Days)",
        )
        st.plotly_chart(fig_trend, use_container_width=True)
    with dow_col:
        dow_order = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
        dow_df = summary_df.copy()
        dow_df["day_of_week"] = pd.Categorical(
            pd.to_datetime(dow_df["event_date"]).dt.day_name(),
            categories=dow_order,
            ordered=True,
        )
        dow_agg = (
            dow_df.groupby(["day_of_week", "language"], observed=True)["total_views"]
            .mean()
            .reset_index()
        )
        fig_dow = px.bar(
            dow_agg,
            x="day_of_week",
            y="total_views",
            color="language",
            barmode="group",
            title="Weekly Traffic Pattern (Average Daily Views by Day of Week)",
        )
        st.plotly_chart(fig_dow, use_container_width=True)

# Hourly Traffic Pattern for selected date
st.subheader(f"1b. Hourly Traffic Pattern ({selected_date})")
hourly_summary_df = load_hourly_summary(publish_version, selected_date)
if hourly_summary_df.empty:
    st.info("No hourly traffic summary loaded for this date.")
else:
    fig_hourly = px.line(
        hourly_summary_df,
        x="event_hour",
        y="total_views",
        color="language",
        markers=True,
        title=f"Hourly Pageviews by Language ({selected_date} UTC)",
    )
    st.plotly_chart(fig_hourly, use_container_width=True)

# Section 2: Top Pages & Long-Tail Distribution
col_left, col_right = st.columns(2)

with col_left:
    st.subheader(f"2. Top {top_n} Pages ({selected_lang.upper()} — {selected_date})")
    top_df = load_top_pages(publish_version, selected_lang, selected_date, top_n)
    fig_top = px.bar(
        top_df.sort_values("total_views", ascending=True),
        x="total_views",
        y="page_title",
        orientation="h",
        title="Top Pages by Daily Views",
    )
    st.plotly_chart(fig_top, use_container_width=True)

with col_right:
    st.subheader(f"3. Long-Tail Distribution ({selected_lang.upper()} — {selected_date})")
    tail_df = load_long_tail(publish_version, selected_lang, selected_date)
    bucket_order = ["1-9", "10-99", "100-999", "1k-10k", "10k+"]
    tail_df["view_bucket"] = pd.Categorical(
        tail_df["view_bucket"], categories=bucket_order, ordered=True
    )
    tail_df = tail_df.sort_values("view_bucket")
    fig_tail = px.bar(
        tail_df,
        x="view_bucket",
        y="page_count",
        log_y=True,
        title="Page Count by Daily View Bucket (Log Scale)",
    )
    st.plotly_chart(fig_tail, use_container_width=True)

# Section 2b: Top Pages by Hour
st.subheader(f"3b. Top {top_n} Pages by Hour ({selected_lang.upper()} — {selected_date})")
available_hours = load_available_hours(publish_version, selected_lang, selected_date)
if not available_hours:
    st.info("No hourly top pages loaded for this date and language.")
else:
    selected_hour = st.selectbox("UTC Hour", available_hours, index=0)
    hourly_top_df = load_hourly_top(
        publish_version, selected_lang, selected_date, selected_hour, top_n
    )
    fig_hourly_top = px.bar(
        hourly_top_df.sort_values("hourly_views", ascending=True),
        x="hourly_views",
        y="page_title",
        orientation="h",
        title=f"Top Pages at {selected_hour} UTC",
    )
    st.plotly_chart(fig_hourly_top, use_container_width=True)

# Section 3: Attention Bursts & Classification
st.subheader(f"4. Attention Bursts & Classification ({selected_lang.upper()} — {selected_date})")
bursts_df = load_attention_bursts(publish_version, selected_lang, selected_date)
if bursts_df.empty:
    st.info("No bursts detected for this date and language under current thresholds.")
else:
    type_counts = bursts_df["attention_type"].value_counts().reset_index()
    type_counts.columns = ["attention_type", "count"]
    fig_types = px.pie(
        type_counts,
        names="attention_type",
        values="count",
        title="Burst Classification Breakdown (short_lived / sustained / recurring)",
    )
    c1, c2 = st.columns([1, 2])
    c1.plotly_chart(fig_types, use_container_width=True)
    c2.dataframe(bursts_df, use_container_width=True)
