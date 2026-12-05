import os

import clickhouse_connect
import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(page_title="Wikipedia Attention Observatory", layout="wide")


@st.cache_resource
def get_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CH_HOST", "clickhouse"),
        port=int(os.getenv("CH_PORT", "8123")),
        username=os.getenv("CH_USER", "wiki_obs"),
        database="wiki_obs",
    )


client = get_client()
st.title("Wikipedia Attention Observatory")

dates_df = client.query_df(
    "SELECT DISTINCT event_date FROM wiki_obs.daily_traffic_summary ORDER BY event_date DESC"
)
if dates_df.empty:
    st.warning("No data loaded in ClickHouse yet. Run `make serving-load` first.")
    st.stop()

available_dates = (
    pd.to_datetime(dates_df["event_date"]).dt.strftime("%Y-%m-%d").tolist()
)

with st.sidebar:
    st.header("Filters")
    selected_date = st.selectbox("UTC Date", available_dates, index=0)
    selected_lang = st.selectbox("Language Edition", ["en", "vi"], index=0)
    top_n = st.slider("Top N Pages", min_value=5, max_value=50, value=20)

# Section 1: Cross-language traffic overview (from Materialized View)
st.subheader("1. Cross-Language Traffic Overview (Materialized View)")
summary_df = client.query_df(
    f"""
    SELECT
        event_date,
        language,
        sum(total_views) AS total_views,
        sum(desktop_views) AS desktop_views,
        sum(mobile_views) AS mobile_views,
        sum(page_count) AS page_count
    FROM wiki_obs.daily_traffic_summary
    GROUP BY event_date, language
    ORDER BY event_date ASC, language ASC
    """
)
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
            title="Daily Total Views by Language",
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
hourly_summary_df = client.query_df(
    f"""
    SELECT event_hour, language, total_views, desktop_views, mobile_views, page_count
    FROM wiki_obs.gold_hourly_traffic_summary
    WHERE event_date = '{selected_date}'
    ORDER BY event_hour ASC, language ASC
    """
)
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
    top_df = client.query_df(
        f"""
        SELECT daily_rank, page_title, total_views, desktop_views, mobile_views, peak_hourly_views
        FROM wiki_obs.gold_pageviews_daily
        WHERE language = '{selected_lang}' AND event_date = '{selected_date}'
        ORDER BY daily_rank ASC
        LIMIT {top_n}
        """
    )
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
    tail_df = client.query_df(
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
        FROM wiki_obs.gold_pageviews_daily
        WHERE language = '{selected_lang}' AND event_date = '{selected_date}'
        GROUP BY view_bucket
        """
    )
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
hours_df = client.query_df(
    f"""
    SELECT DISTINCT event_hour
    FROM wiki_obs.gold_pageviews_hourly_top
    WHERE language = '{selected_lang}' AND event_date = '{selected_date}'
    ORDER BY event_hour ASC
    """
)
if hours_df.empty:
    st.info("No hourly top pages loaded for this date and language.")
else:
    available_hours = (
        pd.to_datetime(hours_df["event_hour"]).dt.strftime("%Y-%m-%d %H:%M:%S").tolist()
    )
    selected_hour = st.selectbox("UTC Hour", available_hours, index=0)
    hourly_top_df = client.query_df(
        f"""
        SELECT hourly_rank, page_title, hourly_views, desktop_views, mobile_views
        FROM wiki_obs.gold_pageviews_hourly_top
        WHERE language = '{selected_lang}'
          AND event_date = '{selected_date}'
          AND event_hour = '{selected_hour}'
        ORDER BY hourly_rank ASC
        LIMIT {top_n}
        """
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
bursts_df = client.query_df(
    f"""
    SELECT
        event_hour,
        page_title,
        hourly_views,
        round(baseline_mean, 1) AS baseline_mean,
        round(z_score, 2) AS z_score,
        round(growth_ratio, 2) AS growth_ratio,
        burst_duration_hours,
        episode_count,
        attention_type
    FROM wiki_obs.gold_attention_bursts
    WHERE language = '{selected_lang}' AND event_date = '{selected_date}'
    ORDER BY z_score DESC
    LIMIT 100
    """
)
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
