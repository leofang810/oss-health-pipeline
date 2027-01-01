"""Open-source tool health dashboard.

Run from the project root:  streamlit run dashboard/app.py
"""
import json
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

DATA = Path(__file__).parent / "data"
REPO_URL = "https://github.com/leofang810/oss-health-pipeline"
BLUE, MUTED = "#257de0", "#9c9c9c"
MIN_ITEMS = 5   # a median of fewer items says little

CATEGORIES = {
    "orchestration": "Orchestration",
    "transformation_quality": "Transformation and quality",
    "ingestion": "Ingestion",
    "query_processing": "Query engines and processing",
    "streaming": "Streaming",
    "table_format": "Table formats",
    "bi_catalog": "BI and data catalogs",
    "vector_search": "Vector search",
    "llm": "LLM tools",
    "mlops": "MLOps",
}


# ---------- data ----------

@st.cache_data
def load(modified: float) -> tuple:   # "modified" refreshes the cache after a new export
    weekly = pd.read_csv(DATA / "metrics_weekly.csv", parse_dates=["week_start"])
    weekly = weekly[weekly["status"] == "active"].copy()
    weekly["category"] = weekly["category"].map(CATEGORIES).fillna(weekly["category"])
    weekly["human_events"] = weekly["total_events"] - weekly["bot_events"]
    daily = pd.read_csv(DATA / "metrics_daily.csv", parse_dates=["activity_date"])
    days = pd.read_csv(DATA / "pipeline_days.csv", parse_dates=["loaded_date"])
    status = json.loads((DATA / "status.json").read_text())
    return weekly, daily, days, status


weekly, daily, days, status = load((DATA / "status.json").stat().st_mtime)
complete_weeks = sorted(weekly.loc[weekly["is_complete"], "week_start"].unique(), reverse=True)


# ---------- helpers ----------

def week_label(week) -> str:
    start = pd.Timestamp(week)
    end = start + pd.Timedelta(days=6)
    return f"{start:%b} {start.day} - {end:%b} {end.day}, {end.year}"


def duration(hours) -> str:
    if pd.isna(hours):
        return "-"
    if hours < 1:
        return f"{hours * 60:.0f} min"
    if hours < 48:
        return f"{hours:.1f} hours"
    return f"{hours / 24:.1f} days"


def ranked_bars(data: pd.DataFrame, value: str, text: alt.Text, tooltips: list) -> alt.Chart:
    """Horizontal bars, already sorted, with the value written at the end of each bar."""
    base = alt.Chart(data).encode(
        y=alt.Y("repo_name:N", sort=None, title=None, axis=alt.Axis(labelLimit=260, ticks=False, domain=False)),
        x=alt.X(f"{value}:Q", axis=None, scale=alt.Scale(domain=[0, max(data[value].max() * 1.12, 1e-6)], nice=False)),
        tooltip=tooltips,
    )
    bars = base.mark_bar(color=BLUE, size=16, cornerRadiusEnd=4)
    labels = base.mark_text(align="left", dx=6, color=MUTED).encode(text=text)
    return (bars + labels).properties(height=alt.Step(26))


def daily_bars(data: pd.DataFrame, value: str, label: str) -> alt.Chart:
    return (
        alt.Chart(data)
        .mark_bar(cornerRadiusEnd=4, color=BLUE)
        .encode(
            x=alt.X("yearmonthdate(activity_date):O", title=None,
                    axis=alt.Axis(format="%b %-d", labelAngle=0, labelOverlap=True, ticks=False)),
            y=alt.Y(f"{value}:Q", title=None, axis=alt.Axis(tickMinStep=1, domain=False, tickCount=4)),
            opacity=alt.condition("datum.is_complete", alt.value(1), alt.value(0.4)),
            tooltip=[
                alt.Tooltip("activity_date:T", title="Day", format="%a, %b %-d"),
                alt.Tooltip(f"{value}:Q", title=label, format=","),
                alt.Tooltip("day_status:N", title="Data"),
            ],
        )
        .properties(height=170)
    )


def need_complete_week() -> bool:
    if complete_weeks:
        return True
    st.info("No complete week has been loaded yet. A week needs all seven days, plus three more for late data.")
    return False


# ---------- pages ----------

COMPARE_METRICS = {
    "Active contributors": ("active_contributors", "Accounts that pushed code, opened a pull request or reviewed one. Known bots are left out."),
    "Merged pull requests": ("pull_requests_merged", "Projects that merge outside GitHub, such as Apache Spark, show 0 here."),
    "Pushes": ("pushes", "Pushes, without known bots. One push can contain many commits. Projects differ in how they push, so compare a tool with itself first."),
    "New stars": ("new_stars", "A sign of interest, not of maintenance."),
    "All activity without bots": ("human_events", "Every public event that wasn't made by a known bot."),
}


def compare_page() -> None:
    st.title("Compare tools")
    st.write("Which open-source data and AI tools are being actively worked on?")
    if not need_complete_week():
        return

    left, middle, right = st.columns(3)
    metric = left.selectbox("Measure", list(COMPARE_METRICS))
    category = middle.selectbox("Category", ["All categories", *sorted(weekly["category"].unique())])
    week = right.selectbox("Week", complete_weeks, format_func=week_label)
    column, note = COMPARE_METRICS[metric]

    now = weekly[weekly["week_start"] == week]
    if category != "All categories":
        now = now[now["category"] == category]
    now = now.sort_values([column, "repo_name"], ascending=[False, True])
    top = now.head(15)

    st.subheader(f"{metric}, {week_label(week)}")
    st.caption(f"{note} Showing the top {len(top)} of {len(now)} tools.")
    st.altair_chart(
        ranked_bars(top, column, alt.Text(f"{column}:Q", format=","), [
            alt.Tooltip("repo_name:N", title="Tool"),
            alt.Tooltip(f"{column}:Q", title=metric, format=","),
            alt.Tooltip("category:N", title="Category"),
        ]),
        width="stretch",
    )

    previous_week = pd.Timestamp(week) - pd.Timedelta(days=7)
    table = now[["repo_name", "active_contributors", "top_two_share", "pull_requests_merged", "pushes", "new_stars", "human_events", "category"]].copy()
    if previous_week in complete_weeks:
        before = weekly[weekly["week_start"] == previous_week].set_index("repo_id")[column]
        table.insert(1, "change", now[column] - now["repo_id"].map(before))
    st.subheader("All tools")
    st.dataframe(
        table, hide_index=True, width="stretch",
        column_config={
            "repo_name": "Tool", "category": "Category",
            "change": st.column_config.NumberColumn("Change", format="%+d", help=f"{metric}, compared with the week before."),
            **{name: st.column_config.NumberColumn(title, format="localized") for name, title in {
                "active_contributors": "Contributors", "pull_requests_merged": "Merged PRs",
                "pushes": "Pushes", "new_stars": "New stars", "human_events": "All activity"}.items()},
            "top_two_share": st.column_config.NumberColumn("Top two's share", format="percent",
                help="Share of pushes, opened pull requests and reviews made by the two most active accounts."),
        },
    )


def detail_page() -> None:
    st.title("Tool detail")
    if not need_complete_week():
        return
    names = sorted(weekly["repo_name"].unique(), key=str.lower)
    left, right = st.columns(2)
    tool = left.selectbox("Tool", names, index=names.index("apache/airflow") if "apache/airflow" in names else 0)
    week = right.selectbox("Week", complete_weeks, format_func=week_label)

    history = weekly[weekly["repo_name"] == tool].set_index("week_start")
    row = history.loc[week]
    previous_week = pd.Timestamp(week) - pd.Timedelta(days=7)
    before = history.loc[previous_week] if previous_week in complete_weeks else None

    st.markdown(f"**{row['category']}** · [{tool} on GitHub](https://github.com/{tool})")
    tiles = st.columns(4)
    for tile, (label, column) in zip(tiles, [
        ("Active contributors", "active_contributors"), ("Pushes", "pushes"),
        ("Merged pull requests", "pull_requests_merged"), ("New stars", "new_stars"),
    ]):
        delta = None if before is None else f"{int(row[column] - before[column]):+,} from week before"
        tile.metric(label, f"{int(row[column]):,}", delta, delta_color="off")

    st.subheader("Does the work depend on one or two accounts?")
    if row["contributions"] < MIN_ITEMS:
        st.write("There was too little activity this week to say.")
    else:
        st.write(
            f"The two most active accounts made **{row['top_two_share']:.0%}** of the "
            f"{int(row['contributions']):,} pushes, opened pull requests and reviews, "
            f"out of {int(row['active_contributors']):,} accounts."
        )
        st.caption("An account isn't always one person's own work. Some people run AI agents through their personal accounts, and GitHub doesn't label that activity as a bot.")

    st.subheader("Daily activity")
    data = daily[daily["repo_name"] == tool].copy()
    data["day_status"] = data["is_complete"].map({True: "Complete", False: "Still arriving"})
    for column, label in [("active_contributors", "Active contributors"), ("pushes", "Pushes, without known bots"), ("new_stars", "New stars")]:
        st.markdown(f"**{label}**")
        st.altair_chart(daily_bars(data, column, label), width="stretch")
    st.caption("Faded bars are recent days. GitHub sends pushes up to three days late, so those numbers will still rise. Days are in UTC.")


SPEED_METRICS = {
    "Time to first response": ("median_hours_to_first_response", "items_with_response", "answered",
        "From opening an issue or pull request to the first comment or review by another account. Known bots are left out. Items nobody has answered yet aren't counted, so see the table for how many were answered."),
    "Time to merge a pull request": ("median_hours_to_merge", "merges_with_known_time", "merged",
        "From opening a pull request to merging it. Pull requests with an unknown opening time are left out."),
    "Time to close an issue": ("median_hours_to_close_issue", "issues_closed", "closed",
        "From opening an issue to closing it, for issues closed that week. Clearing out old issues makes this longer, which can be a good sign."),
}


def speed_page() -> None:
    st.title("Responsiveness")
    st.write("Are issues and pull requests still getting attention?")
    if not need_complete_week():
        return
    left, middle, right = st.columns(3)
    metric = left.selectbox("Measure", list(SPEED_METRICS))
    category = middle.selectbox("Category", ["All categories", *sorted(weekly["category"].unique())])
    week = right.selectbox("Week", complete_weeks, format_func=week_label)
    column, count_column, verb, note = SPEED_METRICS[metric]

    now = weekly[weekly["week_start"] == week].copy()
    if category != "All categories":
        now = now[now["category"] == category]
    now["items_opened"] = now["issues_opened"] + now["pull_requests_opened"]
    now["merges_with_known_time"] = now["pull_requests_merged"] - now["merged_with_unknown_open_time"]
    enough = now[(now[count_column] >= MIN_ITEMS) & now[column].notna()].sort_values(column)
    enough = enough.assign(shown=enough[column].map(duration))

    st.subheader(f"{metric}, {week_label(week)}")
    st.caption(f"{note} Medians, fastest first.")
    if enough.empty:
        st.info("No tool in this category had enough items this week.")
        return
    order = st.segmented_control("Show", ["Fastest 15", "Slowest 15"], default="Fastest 15") if len(enough) > 15 else None
    shown = enough.tail(15) if order == "Slowest 15" else enough.head(15)
    st.altair_chart(
        ranked_bars(shown, column, alt.Text("shown:N"), [
            alt.Tooltip("repo_name:N", title="Tool"),
            alt.Tooltip("shown:N", title="Median"),
            alt.Tooltip(f"{count_column}:Q", title=f"Number {verb}", format=","),
        ]),
        width="stretch",
    )
    hidden = len(now) - len(enough)
    if hidden:
        st.caption(f"{hidden} tools aren't ranked because they had fewer than {MIN_ITEMS} {verb} that week, or none with a known time.")

    if column == "median_hours_to_merge":
        merged, unknown = int(now["pull_requests_merged"].sum()), int(now["merged_with_unknown_open_time"].sum())
        if merged:
            st.warning(
                f"{unknown:,} of {merged:,} merged pull requests ({unknown / merged:.0%}) have an unknown opening time. "
                "Most were opened before this data starts, so real times are probably longer than shown.",
                icon=":material/info:",
            )

    with st.expander("See all tools as a table"):
        table = now.sort_values("repo_name", key=lambda names: names.str.lower())
        st.dataframe(
            pd.DataFrame({
                "Tool": table["repo_name"],
                "First response": table["median_hours_to_first_response"].map(duration),
                "Merge": table["median_hours_to_merge"].map(duration),
                "Close issue": table["median_hours_to_close_issue"].map(duration),
                "Opened": table["items_opened"],
                "Answered, not by a bot": table["items_with_response"],
                "Merged": table["pull_requests_merged"],
                "Issues closed": table["issues_closed"],
            }),
            hide_index=True, width="stretch",
        )


def status_page() -> None:
    st.title("Pipeline status")
    st.write("Is the data up to date, and did every check pass?")
    last_day = days["loaded_date"].max()
    expected = pd.date_range(days["loaded_date"].min(), last_day)
    missing = expected.difference(days["loaded_date"])
    partial = days[days["hours_loaded"] < 24]

    tiles = st.columns(4)
    tiles[0].metric("Latest day loaded (UTC)", f"{last_day:%b} {last_day.day}, {last_day.year}")
    tiles[1].metric("Days loaded", f"{len(days):,}")
    tiles[2].metric("Events for tracked tools", f"{days['events'].sum():,}")
    if status["checks_total"]:
        tiles[3].metric("dbt checks passed", f"{status['checks_passed']} of {status['checks_total']}")

    if len(missing):
        st.warning("Missing days: " + ", ".join(f"{day:%b} {day.day}" for day in missing), icon=":material/warning:")
    if len(partial):
        st.warning("Days with missing hours: " + ", ".join(f"{day:%b} {day.day}" for day in partial["loaded_date"]), icon=":material/warning:")
    if not len(missing) and not len(partial):
        st.success("No gaps: every day since the first one has all 24 hours.", icon=":material/check_circle:")

    st.subheader("Events loaded per day")
    data = days.rename(columns={"loaded_date": "activity_date"}).assign(is_complete=True, day_status="Loaded")
    st.altair_chart(daily_bars(data, "events", "Events"), width="stretch")
    exported = pd.Timestamp(status["exported_at"])
    st.caption(f"Dashboard data exported {exported:%b} {exported.day}, {exported.year} at {exported:%H:%M} UTC. Counts include bots.")


def about_page() -> None:
    first = days["loaded_date"].min()
    st.title("About this data")
    st.markdown(f"""
GitHub stars show how popular a project was. This dashboard looks at whether it's still being **maintained**,
using public GitHub activity for {weekly['repo_id'].nunique()} data and AI tools.

**There is deliberately no single health score.** How much each measure should count depends on what you need, so they're shown separately.

**What to keep in mind**
- **History starts on {first:%B} {first.day}, {first.year}.** The source was missing events before December 3, 2026, so earlier weeks were left out.
- **Low activity isn't always bad.** A stable, finished tool can be quiet.
- **Holidays lower activity.** Late December isn't a normal period, so be careful when comparing it with other weeks.
- **Known bots are left out** of contributor, push and response measures, but some automation still gets through. A few personal
  accounts are active at all 24 hours of the day, probably because their owners run AI agents through them.
- **Only public activity counts.** Work done elsewhere, such as on mailing lists or in private repositories, isn't included.

**Source:** GitHub's public events, collected by [OpenDigger](https://github.com/X-lab2017/open-digger). It doesn't catch everything. In ten
spot checks against GitHub's own counts, this data included 92% of pull requests, ranging from 88% to 98%.

**Code and methods:** [{REPO_URL.removeprefix('https://')}]({REPO_URL})
""")


st.set_page_config(page_title="Open-source tool health", page_icon=":material/monitor_heart:", layout="wide")
st.navigation([
    st.Page(compare_page, title="Compare tools", icon=":material/bar_chart:", default=True),
    st.Page(detail_page, title="Tool detail", icon=":material/search:"),
    st.Page(speed_page, title="Responsiveness", icon=":material/schedule:"),
    st.Page(status_page, title="Pipeline status", icon=":material/check_circle:"),
    st.Page(about_page, title="About this data", icon=":material/info:"),
]).run()
