from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Any

import clickhouse_connect
import pandas as pd
import plotly.express as px
import streamlit as st

try:
    from serving.migrations import (
        resolve_active_generation,
        resolve_active_stream_generation,
        validate_identifier,
        validate_table_prefix,
    )
except ImportError:
    from migrations import (  # type: ignore[no-redef]
        resolve_active_generation,
        resolve_active_stream_generation,
        validate_identifier,
        validate_table_prefix,
    )

SOURCE_MODE_BATCH = "Historical batch"
SOURCE_MODE_STREAM = "Streaming replay"
SOURCE_MODE_ARCHIVE = "Historical burst examples"

CH_HOST = os.getenv("CH_HOST", "clickhouse")
CH_PORT = int(os.getenv("CH_PORT", "8123"))
CH_USER = os.getenv("CH_USER", "wiki_obs")
CH_PASSWORD = os.getenv("CH_PASSWORD", "")
CH_DB = os.getenv("CH_DB", "wiki_obs")
CH_SECURE = os.getenv("CH_SECURE", "").lower() in ("1", "true", "yes")


@dataclass(frozen=True)
class PublicationState:
    status: str  # "ok" | "empty" | "error"
    generation_id: str
    table_prefix: str
    metadata: dict[str, Any]
    error_kind: str | None = None
    error_message: str | None = None
    fetched_at: datetime | None = None


def _new_client():
    """Create a short-lived ClickHouse HTTP client safe for concurrent Streamlit sessions."""
    kwargs: dict[str, Any] = {
        "host": CH_HOST,
        "port": CH_PORT,
        "username": CH_USER,
        "password": CH_PASSWORD,
        "database": CH_DB,
    }
    if CH_SECURE:
        kwargs["secure"] = True
    return clickhouse_connect.get_client(**kwargs)


def _query_df(sql: str, parameters: dict | None = None) -> pd.DataFrame:
    client = _new_client()
    try:
        return client.query_df(sql, parameters=parameters or {})
    finally:
        client.close()


def _qualified_table(table_prefix: str, short_name: str, database: str = CH_DB) -> str:
    db = validate_identifier(database)
    prefix = validate_table_prefix(table_prefix)
    return f"{db}.{prefix}{short_name}"


def classify_clickhouse_error(exc: Exception) -> str:
    """Classify backend ClickHouse failures transparently instead of masking them."""
    msg = f"{type(exc).__name__}: {exc}".lower()
    if any(
        tok in msg
        for tok in (
            "authentication",
            "access denied",
            "not enough privileges",
            "wrong password",
            "unknown user",
            "code: 192",
            "code: 497",
            "code: 516",
            " 401",
            " 403",
        )
    ):
        return "auth_error"
    if any(
        tok in msg
        for tok in (
            "unknown_table",
            "unknown_identifier",
            "unknown_column",
            "unknown column",
            "does not exist",
            "doesn't exist",
            "code: 60",
            "code: 47",
            "code: 81",
        )
    ):
        return "schema_error"
    if isinstance(exc, (OSError, TimeoutError, ConnectionError)) or any(
        tok in msg
        for tok in (
            "connection",
            "timed out",
            "timeout",
            "refused",
            "name or service not known",
            "failed to resolve",
        )
    ):
        return "connection_error"
    return "query_error"


def _resolve_publication(
    resolver_fn, client=None, database: str = CH_DB
) -> PublicationState:
    """Resolve an active committed ClickHouse generation without masking backend errors."""
    now_utc = datetime.now(timezone.utc)
    own_client = client is None
    ch_client = client
    try:
        if own_client:
            ch_client = _new_client()
        gen = resolver_fn(ch_client, database=database)
        if gen is None:
            return PublicationState(
                status="empty",
                generation_id="",
                table_prefix="",
                metadata={},
                fetched_at=now_utc,
            )
        return PublicationState(
            status="ok",
            generation_id=gen["generation_id"],
            table_prefix=gen["table_prefix"],
            metadata=gen,
            fetched_at=now_utc,
        )
    except Exception as exc:
        return PublicationState(
            status="error",
            generation_id="",
            table_prefix="",
            metadata={},
            error_kind=classify_clickhouse_error(exc),
            error_message="Could not read the publication. Check ClickHouse connectivity and permissions.",
            fetched_at=now_utc,
        )
    finally:
        if own_client and ch_client is not None:
            try:
                ch_client.close()
            except Exception:
                pass


def get_active_publication(client=None, database: str = CH_DB) -> PublicationState:
    """Resolve the active committed ClickHouse batch generation without masking backend errors."""
    return _resolve_publication(resolve_active_generation, client=client, database=database)


def get_active_stream_publication(client=None, database: str = CH_DB) -> PublicationState:
    """Resolve the active committed ClickHouse streaming replay generation."""
    return _resolve_publication(resolve_active_stream_generation, client=client, database=database)


def _parse_utc_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str) and value.strip():
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    return None


def compute_publication_age_seconds(
    pub: PublicationState, now_utc: datetime | None = None
) -> float | None:
    now = now_utc or datetime.now(timezone.utc)
    ref_dt = _parse_utc_timestamp((pub.metadata or {}).get("published_at")) or pub.fetched_at
    if ref_dt is None:
        return None
    return max(0.0, (now - ref_dt.astimezone(timezone.utc)).total_seconds())


def format_age(age_seconds: float | None) -> str:
    if age_seconds is None:
        return "unknown"
    secs = int(age_seconds)
    if secs < 60:
        return f"{secs}s"
    mins, rem_s = divmod(secs, 60)
    if mins < 60:
        return f"{mins}m {rem_s}s"
    hours, rem_m = divmod(mins, 60)
    return f"{hours}h {rem_m}m"


def format_freshness_banner(
    pub: PublicationState, ui_refreshed_at: datetime | None = None
) -> dict[str, str]:
    """Build structured UTC freshness, coverage, and finality labels for the UI header."""
    meta = pub.metadata or {}
    pub_dt = _parse_utc_timestamp(meta.get("published_at"))
    published_at_str = (
        pub_dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        if pub_dt is not None
        else str(meta.get("published_at") or "N/A")
    )
    cutoff_raw = str(meta.get("cutoff_hour") or "").strip()
    cutoff_str = cutoff_raw if cutoff_raw else "N/A"

    expected_hours = int(meta.get("expected_hours") or 0)
    available_hours = int(meta.get("available_hours") or 0)
    coverage_str = (
        f"{available_hours}/{expected_hours}h" if expected_hours > 0 else "N/A"
    )
    coverage_status = str(meta.get("coverage_status") or "").lower()
    pub_status = str(meta.get("publication_status") or "").lower()
    if pub_status in ("final", "provisional"):
        status_badge = pub_status.upper()
    elif coverage_status == "complete":
        status_badge = "FINAL"
    elif coverage_status == "partial":
        status_badge = "PROVISIONAL"
    else:
        status_badge = "UNKNOWN"

    ui_dt = (ui_refreshed_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return {
        "cutoff_hour": cutoff_str,
        "published_at": published_at_str,
        "coverage": coverage_str,
        "coverage_status": coverage_status or "unknown",
        "publication_status": status_badge,
        "ui_refreshed_at": ui_dt.strftime("%Y-%m-%d %H:%M:%S UTC"),
        "generation_id": pub.generation_id or "N/A",
        "run_id": str(meta.get("run_id") or pub.generation_id or "N/A"),
    }


def format_stream_freshness_banner(
    pub: PublicationState, ui_refreshed_at: datetime | None = None
) -> dict[str, str]:
    """Build structured UTC freshness, event-time window, and provisional labels for streaming replay."""
    meta = pub.metadata or {}
    pub_dt = _parse_utc_timestamp(meta.get("published_at"))
    published_at_str = (
        pub_dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        if pub_dt is not None
        else str(meta.get("published_at") or "N/A")
    )
    start_h = str(meta.get("start_hour") or "").strip()
    end_h = str(meta.get("end_hour") or "").strip()
    event_time_range = f"{start_h} .. {end_h}" if (start_h and end_h) else "empty"
    cutoff_str = str(meta.get("cutoff_hour") or "").strip() or "N/A"
    expected_hours = int(meta.get("expected_hours") or 0)
    complete_hours = int(meta.get("complete_hours") or 0)
    in_progress_hours = int(meta.get("in_progress_hours") or 0)
    coverage_scope = str(meta.get("coverage_scope") or "full").upper()
    coverage_str = (
        f"{complete_hours}/{expected_hours}h ({coverage_scope})"
        if expected_hours > 0
        else f"0/0h ({coverage_scope})"
    )
    ui_dt = (ui_refreshed_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return {
        "source_mode": "STREAMING REPLAY (PROVISIONAL)",
        "event_time_range": event_time_range,
        "cutoff_hour": cutoff_str,
        "published_at": published_at_str,
        "coverage": coverage_str,
        "coverage_scope": coverage_scope,
        "in_progress_hours": str(in_progress_hours),
        "session_id": str(meta.get("session_id") or "N/A"),
        "generation_id": pub.generation_id or "N/A",
        "run_id": str(meta.get("run_id") or pub.generation_id or "N/A"),
        "ui_refreshed_at": ui_dt.strftime("%Y-%m-%d %H:%M:%S UTC"),
    }


@st.cache_data(ttl=300)
def load_available_dates(generation_id: str, table_prefix: str) -> list[str]:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "daily_traffic_summary")
    df = _query_df(
        f"""
        SELECT DISTINCT event_date
        FROM {tbl}
        ORDER BY event_date DESC
        """
    )
    if df.empty:
        return []
    return pd.to_datetime(df["event_date"]).dt.strftime("%Y-%m-%d").tolist()


@st.cache_data(ttl=300)
def load_daily_summary(
    generation_id: str, table_prefix: str, selected_date: str, window_days: int
) -> pd.DataFrame:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "daily_traffic_summary")
    return _query_df(
        f"""
        SELECT
            event_date,
            language,
            sum(total_views) AS total_views,
            sum(desktop_views) AS desktop_views,
            sum(mobile_views) AS mobile_views,
            sum(page_count) AS page_count
        FROM {tbl}
        WHERE event_date BETWEEN dateSub(DAY, greatest(0, %(window_days)s - 1), toDate(%(selected_date)s))
                             AND toDate(%(selected_date)s)
        GROUP BY event_date, language
        ORDER BY event_date ASC, language ASC
        """,
        parameters={"selected_date": selected_date, "window_days": window_days},
    )


@st.cache_data(ttl=300)
def load_hourly_summary(
    generation_id: str, table_prefix: str, selected_date: str
) -> pd.DataFrame:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "gold_hourly_traffic_summary")
    return _query_df(
        f"""
        SELECT event_hour, language, total_views, desktop_views, mobile_views, page_count
        FROM {tbl}
        WHERE event_date = toDate(%(selected_date)s)
        ORDER BY event_hour ASC, language ASC
        """,
        parameters={"selected_date": selected_date},
    )


@st.cache_data(ttl=300)
def load_top_pages(
    generation_id: str, table_prefix: str, selected_lang: str, selected_date: str, top_n: int
) -> pd.DataFrame:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "gold_pageviews_daily")
    return _query_df(
        f"""
        SELECT daily_rank, page_title, total_views, desktop_views, mobile_views, peak_hourly_views
        FROM {tbl}
        WHERE language = %(lang)s AND event_date = toDate(%(selected_date)s)
        ORDER BY daily_rank ASC
        LIMIT %(top_n)s
        """,
        parameters={"lang": selected_lang, "selected_date": selected_date, "top_n": int(top_n)},
    )


@st.cache_data(ttl=300)
def load_long_tail(
    generation_id: str, table_prefix: str, selected_lang: str, selected_date: str
) -> pd.DataFrame:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "gold_pageviews_daily")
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
        FROM {tbl}
        WHERE language = %(lang)s AND event_date = toDate(%(selected_date)s)
        GROUP BY view_bucket
        """,
        parameters={"lang": selected_lang, "selected_date": selected_date},
    )


def compute_normalized_language_index(summary_df: pd.DataFrame) -> pd.DataFrame:
    """Compute Base=100 per-language normalized daily traffic index for cross-edition comparison."""
    if summary_df is None or getattr(summary_df, "empty", True):
        return summary_df
    df = summary_df.copy()
    lang_means = df.groupby("language")["total_views"].transform("mean").astype(float)
    df["normalized_index"] = df["total_views"].astype(float) / lang_means.where(lang_means > 0.0, 1.0) * 100.0
    return df


@st.cache_data(ttl=300)
def load_long_tail_concentration(
    generation_id: str, table_prefix: str, selected_lang: str, selected_date: str
) -> pd.DataFrame:
    """Compute Top-10 / Top-100 / Top-1000 / Top-1% share of total daily views."""
    _ = generation_id
    tbl = _qualified_table(table_prefix, "gold_pageviews_daily")
    return _query_df(
        f"""
        WITH totals AS (
            SELECT
                count() AS total_pages_cnt,
                sum(total_views) AS grand_total_views
            FROM {tbl}
            WHERE language = %(lang)s AND event_date = toDate(%(selected_date)s)
        )
        SELECT
            totals.total_pages_cnt AS total_pages,
            totals.grand_total_views AS total_views,
            round(if(totals.grand_total_views > 0, sumIf(g.total_views, g.daily_rank <= 10) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_10_share_pct,
            round(if(totals.grand_total_views > 0, sumIf(g.total_views, g.daily_rank <= 100) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_100_share_pct,
            round(if(totals.grand_total_views > 0, sumIf(g.total_views, g.daily_rank <= 1000) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_1000_share_pct,
            round(if(totals.grand_total_views > 0, sumIf(g.total_views, g.daily_rank <= greatest(1, toUInt64(ceil(totals.total_pages_cnt * 0.01)))) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_1pct_share_pct
        FROM {tbl} AS g
        CROSS JOIN totals
        WHERE g.language = %(lang)s AND g.event_date = toDate(%(selected_date)s)
        GROUP BY totals.total_pages_cnt, totals.grand_total_views
        """,
        parameters={"lang": selected_lang, "selected_date": selected_date},
    )


@st.cache_data(ttl=300)
def load_available_hours(
    generation_id: str, table_prefix: str, selected_lang: str, selected_date: str
) -> list[str]:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "gold_pageviews_hourly_top")
    df = _query_df(
        f"""
        SELECT DISTINCT event_hour
        FROM {tbl}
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
    generation_id: str,
    table_prefix: str,
    selected_lang: str,
    selected_date: str,
    selected_hour: str,
    top_n: int,
) -> pd.DataFrame:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "gold_pageviews_hourly_top")
    return _query_df(
        f"""
        SELECT hourly_rank, page_title, hourly_views, desktop_views, mobile_views
        FROM {tbl}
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
def load_attention_bursts(
    generation_id: str, table_prefix: str, selected_lang: str, selected_date: str
) -> pd.DataFrame:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "gold_attention_bursts")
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
        FROM {tbl}
        WHERE language = %(lang)s AND event_date = toDate(%(selected_date)s)
        ORDER BY z_score DESC, event_hour DESC
        LIMIT 100
        """,
        parameters={"lang": selected_lang, "selected_date": selected_date},
    )


@st.cache_data(ttl=300)
def load_burst_classification_summary(
    generation_id: str, table_prefix: str, selected_lang: str, selected_date: str
) -> pd.DataFrame:
    """Aggregate burst classifications across the entire `(language, event_date)` range."""
    _ = generation_id
    tbl = _qualified_table(table_prefix, "gold_attention_bursts")
    return _query_df(
        f"""
        SELECT
            attention_type,
            count() AS page_hour_count,
            uniqExact(tuple(page_title, episode_id)) AS episode_count
        FROM {tbl}
        WHERE language = %(lang)s AND event_date = toDate(%(selected_date)s)
        GROUP BY attention_type
        ORDER BY page_hour_count DESC
        """,
        parameters={"lang": selected_lang, "selected_date": selected_date},
    )


@st.cache_data(ttl=60)
def load_stream_hourly_summary(generation_id: str, table_prefix: str) -> pd.DataFrame:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "stream_hourly_traffic_summary")
    return _query_df(
        f"""
        SELECT event_hour, language, total_views, desktop_views, mobile_views, page_count
        FROM {tbl}
        ORDER BY event_hour ASC, language ASC
        """
    )


@st.cache_data(ttl=60)
def load_stream_available_hours(
    generation_id: str, table_prefix: str, selected_lang: str
) -> list[str]:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "stream_pageviews_hourly_top")
    df = _query_df(
        f"""
        SELECT DISTINCT event_hour
        FROM {tbl}
        WHERE language = %(lang)s
        ORDER BY event_hour DESC
        """,
        parameters={"lang": selected_lang},
    )
    if df.empty:
        return []
    return pd.to_datetime(df["event_hour"]).dt.strftime("%Y-%m-%d %H:%M:%S").tolist()


@st.cache_data(ttl=60)
def load_stream_hourly_top(
    generation_id: str,
    table_prefix: str,
    selected_lang: str,
    selected_hour: str,
    top_n: int,
) -> pd.DataFrame:
    _ = generation_id
    tbl = _qualified_table(table_prefix, "stream_pageviews_hourly_top")
    return _query_df(
        f"""
        SELECT hourly_rank, page_title, hourly_views, desktop_views, mobile_views
        FROM {tbl}
        WHERE language = %(lang)s
          AND event_hour = parseDateTimeBestEffort(%(selected_hour)s, 'UTC')
        ORDER BY hourly_rank ASC
        LIMIT %(top_n)s
        """,
        parameters={
            "lang": selected_lang,
            "selected_hour": selected_hour,
            "top_n": int(top_n),
        },
    )


def _render_streaming_replay_mode() -> None:
    pub = get_active_stream_publication()
    if pub.status == "ok":
        st.session_state["last_good_stream_publication"] = pub
        active_pub = pub
    elif pub.status == "error":
        last_good: PublicationState | None = st.session_state.get("last_good_stream_publication")
        if last_good is not None and last_good.status == "ok":
            age_secs = compute_publication_age_seconds(last_good)
            st.warning(
                f"**DEGRADED / STALE STREAM** — Live ClickHouse check failed (`{pub.error_kind}`: "
                f"{pub.error_message}). Pinned to last committed stream generation "
                f"`{last_good.generation_id}` (age `{format_age(age_secs)}`)."
            )
            active_pub = last_good
        else:
            st.error(
                f"ClickHouse stream backend error (`{pub.error_kind}`): {pub.error_message}"
            )
            st.stop()
            return
    else:
        st.info(
            "No active Streaming Replay publication in ClickHouse yet (or stream mode rolled back). "
            "Start a streaming session and run `stream_publisher.py` to publish provisional replay metrics."
        )
        st.stop()
        return

    banner = format_stream_freshness_banner(active_pub)
    st.info(
        f"**{banner['source_mode']}** — Historical replay data is provisional and never combined with "
        "Historical batch totals. See **Historical burst examples** for saved batch cases."
    )
    b1, b2, b3, b4, b5 = st.columns(5)
    b1.metric("Historical Event Time (UTC)", banner["event_time_range"])
    b2.metric("Data Cutoff (UTC)", banner["cutoff_hour"])
    b3.metric("Coverage / Scope", banner["coverage"])
    b4.metric("Wall-Clock Published (UTC)", banner["published_at"])
    b5.metric("Stream Generation", banner["generation_id"])
    st.caption(
        f"Session ID: `{banner['session_id']}` | Run ID: `{banner['run_id']}` | "
        f"In-progress hours: `{banner['in_progress_hours']}` | UI refreshed (wall-clock): `{banner['ui_refreshed_at']}` | "
        "Switch to **Historical batch** for causal attention burst inspection."
    )

    gen_id = active_pub.generation_id
    tbl_prefix = active_pub.table_prefix

    with st.sidebar:
        st.header("Streaming Replay Filters")
        selected_lang = st.selectbox("Language Edition", ["en", "vi"], index=0, key="stream_lang")
        top_n = st.slider("Top N Pages", min_value=5, max_value=50, value=20, key="stream_top_n")

    st.subheader("1. Streaming Replay EN vs VI Hourly Traffic (Provisional)")
    hourly_df = load_stream_hourly_summary(gen_id, tbl_prefix)
    if hourly_df.empty:
        st.warning(
            f"Stream generation `{gen_id}` currently contains 0 hourly rows "
            "(empty correction or no completed hours in window)."
        )
    else:
        totals_by_lang = hourly_df.groupby("language", as_index=False).agg(
            total_views=("total_views", "sum"),
            mobile_views=("mobile_views", "sum"),
            page_count=("page_count", "max"),
        )
        cols = st.columns(max(len(totals_by_lang), 1))
        for col, (_, row) in zip(cols, totals_by_lang.iterrows()):
            mobile_share = (row["mobile_views"] / max(row["total_views"], 1)) * 100.0
            col.metric(
                label=f"{row['language'].upper()} Replay Views",
                value=f"{int(row['total_views']):,}",
                delta=f"Mobile: {mobile_share:.1f}% | Peak Pages/hr: {int(row['page_count']):,}",
            )
        fig_hourly = px.line(
            hourly_df,
            x="event_hour",
            y="total_views",
            color="language",
            markers=True,
            title="Provisional Replayed Hourly Views by Language (Historical Event Time UTC)",
        )
        st.plotly_chart(fig_hourly, use_container_width=True)

    st.subheader(f"2. Streaming Replay Top {top_n} Pages ({selected_lang.upper()})")
    avail_hours = load_stream_available_hours(gen_id, tbl_prefix, selected_lang)
    if not avail_hours:
        st.info("No provisional hourly top-page rankings available for this language.")
    else:
        selected_hour = st.selectbox("Replay Event Hour (UTC)", avail_hours, index=0, key="stream_hour")
        top_df = load_stream_hourly_top(gen_id, tbl_prefix, selected_lang, selected_hour, top_n)
        fig_top = px.bar(
            top_df.sort_values("hourly_views", ascending=True),
            x="hourly_views",
            y="page_title",
            orientation="h",
            title=f"Provisional Top Pages at {selected_hour} UTC (Replay Event Time)",
        )
        st.plotly_chart(fig_top, use_container_width=True)


def _render_historical_examples() -> None:
    archive = json.loads(Path(__file__).with_name("historical_bursts.json").read_text(encoding="utf-8"))
    st.header("Historical burst examples")
    st.caption(f"Saved batch observations from {archive['run']} · {archive['generation']}")
    st.info("These examples come from the original November pilot before the parser correction. "
            "They are separate from the active publication and replay totals.")
    lang = st.sidebar.selectbox("Language Edition", ["vi", "en"], key="archive_lang")
    cases = archive[lang]
    index = st.selectbox(
        "Observation (UTC)", range(len(cases)),
        format_func=lambda i: f"{cases[i]['event_hour']} · {cases[i]['page_title']}",
    )
    row = cases[index]
    st.subheader(row["page_title"].replace("_", " "))
    a, b, c = st.columns(3)
    a.metric("Hourly views", f"{row['hourly_views']:,}")
    b.metric("Prior mean (168h window)", f"{row['baseline_mean']:,.2f}")
    c.metric("Smoothed growth", f"{row['growth_ratio']:,.2f}×")
    st.write(
        f"At this hour the burst was **{row['attention_type'].replace('_', ' ')}**. "
        f"The episode had lasted **{row['burst_duration_hours']} h** so far. "
        f"Observed episodes in the recurrence window: {row['episode_count']}."
    )
    st.caption(f"Smoothed z-score {row['z_score']:.2f}. Detection requires 24 observed prior hours, "
               "at least 100 views, a z-score of 3 or higher and at least 2× growth. "
               "The metric cannot identify the cause of a spike.")


def main() -> None:
    st.set_page_config(page_title="Wikipedia Attention Observatory", layout="wide")

    title_col, refresh_col = st.columns([5, 1])
    with title_col:
        st.title("Wikipedia Attention Observatory")
    with refresh_col:
        if st.button("Refresh Data", use_container_width=True):
            st.cache_data.clear()

    selected_mode = (
        st.sidebar.radio(
            "Data Source Mode",
            [SOURCE_MODE_BATCH, SOURCE_MODE_STREAM, SOURCE_MODE_ARCHIVE],
            key="data_source_mode",
            index=0,
            help="Historical batch and Streaming replay are isolated publications and never combined.",
        )
        if hasattr(st.sidebar, "radio")
        else SOURCE_MODE_BATCH
    )
    if selected_mode == SOURCE_MODE_ARCHIVE:
        _render_historical_examples()
        return
    if selected_mode == SOURCE_MODE_STREAM:
        _render_streaming_replay_mode()
        return

    pub = get_active_publication()
    if pub.status == "ok":
        st.session_state["last_good_publication"] = pub
        active_pub = pub
    elif pub.status == "error":
        last_good: PublicationState | None = st.session_state.get("last_good_publication")
        if last_good is not None and last_good.status == "ok":
            age_secs = compute_publication_age_seconds(last_good)
            st.warning(
                f"**DEGRADED / STALE** — Live ClickHouse check failed (`{pub.error_kind}`: "
                f"{pub.error_message}). Pinned to last committed generation "
                f"`{last_good.generation_id}` (published `{last_good.metadata.get('published_at')}`, "
                f"age `{format_age(age_secs)}`)."
            )
            active_pub = last_good
        else:
            st.error(
                f"ClickHouse backend error (`{pub.error_kind}`): {pub.error_message}"
            )
            st.stop()
            return
    else:
        st.warning("No committed publications in ClickHouse yet. Run `make serving-load` first.")
        st.stop()
        return

    banner = format_freshness_banner(active_pub)
    b1, b2, b3, b4, b5 = st.columns(5)
    b1.metric("Data Cutoff (UTC)", banner["cutoff_hour"])
    b2.metric("Published At (UTC)", banner["published_at"])
    b3.metric(
        "Coverage / Status",
        f"{banner['coverage']} ({banner['publication_status']})",
    )
    b4.metric("UI Refreshed At (UTC)", banner["ui_refreshed_at"])
    b5.metric("Generation ID", banner["generation_id"])
    st.caption(
        f"Run ID: `{banner['run_id']}` | Coverage state: `{banner['coverage_status']}` | "
        f"Publication state: `{banner['publication_status']}`"
    )

    gen_id = active_pub.generation_id
    tbl_prefix = active_pub.table_prefix

    available_dates = load_available_dates(gen_id, tbl_prefix)
    if not available_dates:
        st.warning(
            f"Generation `{gen_id}` contains 0 rows across serving dates "
            "(empty publication or all hours unpublished/zero-view)."
        )
        st.stop()
        return

    with st.sidebar:
        st.header("Filters")
        selected_date = st.selectbox("UTC Date", available_dates, index=0)
        selected_lang = st.selectbox("Language Edition", ["en", "vi"], index=0)
        top_n = st.slider("Top N Pages", min_value=5, max_value=50, value=20)
        history_window = st.selectbox("Trend Window (Days)", [14, 30, 90, 365], index=1)

    st.subheader("1. Cross-Language Traffic Overview")
    summary_df = load_daily_summary(gen_id, tbl_prefix, selected_date, history_window)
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

        norm_df = compute_normalized_language_index(summary_df)
        fig_norm = px.line(
            norm_df,
            x="event_date",
            y="normalized_index",
            color="language",
            markers=True,
            title=f"Normalized Daily Traffic Index by Language (Base = 100 Mean over {history_window} Days)",
        )
        st.plotly_chart(fig_norm, use_container_width=True)
        st.caption(
            "Scale & Entity Note: EN typically exceeds VI in absolute traffic volume, so Base=100 normalization compares "
            "relative daily movement; identical `page_title` strings across EN and VI do not necessarily denote the same entity."
        )

    st.subheader(f"1b. Hourly Traffic Pattern ({selected_date})")
    hourly_summary_df = load_hourly_summary(gen_id, tbl_prefix, selected_date)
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

    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader(f"2. Top {top_n} Pages ({selected_lang.upper()} — {selected_date})")
        top_df = load_top_pages(gen_id, tbl_prefix, selected_lang, selected_date, top_n)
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
        tail_df = load_long_tail(gen_id, tbl_prefix, selected_lang, selected_date)
        bucket_order = ["1-9", "10-99", "100-999", "1k-10k", "10k+"]
        tail_df["view_bucket"] = pd.Categorical(
            tail_df["view_bucket"], categories=bucket_order, ordered=True
        )
        tail_df = tail_df.sort_values("view_bucket")
        if "bucket_views" in tail_df.columns and tail_df["bucket_views"].sum() > 0:
            tail_df["view_share_pct"] = (
                tail_df["bucket_views"].astype(float) / float(tail_df["bucket_views"].sum())
            ) * 100.0
        else:
            tail_df["view_share_pct"] = 0.0
        fig_tail = px.bar(
            tail_df,
            x="view_bucket",
            y="page_count",
            log_y=True,
            title="Page Count by Daily View Bucket (Log Scale)",
        )
        st.plotly_chart(fig_tail, use_container_width=True)
        fig_share = px.bar(
            tail_df,
            x="view_bucket",
            y="view_share_pct",
            title="Total View Share (%) by Daily View Bucket",
        )
        st.plotly_chart(fig_share, use_container_width=True)
        conc_df = load_long_tail_concentration(gen_id, tbl_prefix, selected_lang, selected_date)
        if conc_df is not None and not getattr(conc_df, "empty", True):
            st.dataframe(conc_df, use_container_width=True)

    st.subheader(f"3b. Top {top_n} Pages by Hour ({selected_lang.upper()} — {selected_date})")
    available_hours = load_available_hours(gen_id, tbl_prefix, selected_lang, selected_date)
    if not available_hours:
        st.info("No hourly top pages loaded for this date and language.")
    else:
        selected_hour = st.selectbox("UTC Hour", available_hours, index=0)
        hourly_top_df = load_hourly_top(
            gen_id, tbl_prefix, selected_lang, selected_date, selected_hour, top_n
        )
        fig_hourly_top = px.bar(
            hourly_top_df.sort_values("hourly_views", ascending=True),
            x="hourly_views",
            y="page_title",
            orientation="h",
            title=f"Top Pages at {selected_hour} UTC",
        )
        st.plotly_chart(fig_hourly_top, use_container_width=True)

    st.subheader(f"4. Attention Bursts & Classification ({selected_lang.upper()} — {selected_date})")
    burst_summary_df = load_burst_classification_summary(
        gen_id, tbl_prefix, selected_lang, selected_date
    )
    bursts_df = load_attention_bursts(gen_id, tbl_prefix, selected_lang, selected_date)

    if burst_summary_df.empty and bursts_df.empty:
        st.info("No bursts detected under thresholds (does not imply zero traffic).")
    else:
        fig_types = px.pie(
            burst_summary_df,
            names="attention_type",
            values="page_hour_count",
            hover_data=["episode_count"],
            title="Burst Classification Breakdown (All Page-Hours on Date)",
        )
        c1, c2 = st.columns([1, 2])
        with c1:
            st.plotly_chart(fig_types, use_container_width=True)
            st.dataframe(burst_summary_df, use_container_width=True)
        with c2:
            st.markdown("**Top 100 Burst Page-Hours (Ordered by Z-Score)**")
            st.dataframe(bursts_df, use_container_width=True)

    with st.expander("Metric Definitions & Scope"):
        st.markdown(
            "- **Observed Baseline (`baseline_mean`):** Trailing mean over observed non-zero hours "
            "in the lookback window (`baseline_observed_hours`).\n"
            "- **Causal Label (`attention_type`):** `short_lived`, `sustained` (>= 24h elapsed), or "
            "`recurring` (>= 2 distinct episodes in trailing horizon), computed strictly causally using "
            "only data up to `event_hour`.\n"
            "- **Elapsed Duration (`burst_duration_hours`):** Total elapsed hours from episode start "
            "through `event_hour` (inclusive), including gaps <= 2h.\n"
            "- **Active Burst Hours (`burst_active_hours`):** Number of actual bursting hours in the "
            "episode so far.\n"
            "- **Page-Hour vs Unique Episode:** The breakdown chart counts **all page-hours** on the "
            "selected date (not just top 100) alongside `episode_count` (unique `(page_title, episode_id)` pairs)."
        )


def _running_in_streamlit() -> bool:
    try:
        from streamlit.runtime.scriptrunner import get_script_run_ctx

        return get_script_run_ctx() is not None
    except Exception:
        return False


if __name__ == "__main__" or _running_in_streamlit():
    main()
