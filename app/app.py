"""Retail Demand Intelligence dashboard (ADSP 31011 final project).
 
Reads pre-exported Gold-layer CSVs from app/data/ - no Databricks connection.
Sidebar filters (Year, Channel) re-aggregate the data in pandas, so charts and
their interpretation sentences always match the current selection.
"""
import calendar
from pathlib import Path
 
import pandas as pd
import plotly.express as px
import streamlit as st
 
DATA = Path(__file__).parent / "data"  # works locally and on Community Cloud
 
st.set_page_config(page_title="Retail Demand Intelligence", layout="wide")
 
# Colour discipline (Session 5): red/green/yellow are reserved for meaning, so
# channels use a brown / light blue / magenta set; red is used only for
# the anomaly annotation.
PREFERRED_CHANNELS = ["In-Store", "Online", "Mobile App"]
CHANNEL_COLORS = {"In-Store": "#8c5a2b", "Online": "#4aa8e0", "Mobile App": "#c2418a"}
YEAR_PALETTE = ["#8da0b5", "#1f4e79", "#3b6ea5", "#c3ced9"]
ALERT = "#c0392b"
QUIET = "#5b7a99"
TEMPLATE = "plotly_white"
 
 
@st.cache_data
def load(name: str) -> pd.DataFrame:
    return pd.read_csv(DATA / f"{name}.csv")
 
 
@st.cache_data
def loaded_at() -> pd.Timestamp:
    """Timestamp of the last (re)load; resets when the cache is cleared."""
    return pd.Timestamp.now(tz="America/Chicago")
 
 
def ct(ts: pd.Timestamp) -> str:
    """Format a timestamp as Central Time (America/Chicago), seconds included."""
    return f"{ts:%Y-%m-%d %H:%M:%S} Central Time"
 
 
def money(x: float) -> str:
    return f"${x:,.0f}"
 
 
def show(fig, interpretation: str, source: str, note: str | None = None):
    """Render a chart with its interpretation, optional note, and source line."""
    st.plotly_chart(fig)
    st.markdown("**Interpretation:** " + interpretation.replace("$", "\\$"))
    if note:
        st.caption(note)
    st.caption(f"Source: {source}")
 
 
st.title("Retail Demand Intelligence")
st.write(
    "Net revenue, return risk and demand patterns across channels, categories "
    "and regions for the merchandising and operations teams."
)
 
# Refresh lives in the sidebar (Session 5, production pattern 6). on_click runs
# before the rerun, so the cache is cleared first and the data reloads.
def refresh():
    st.cache_data.clear()
    st.session_state["just_refreshed"] = True
 
 
st.sidebar.button("Refresh data", on_click=refresh)
if st.session_state.pop("just_refreshed", False):
    st.toast("Data refreshed")
st.sidebar.caption(f"Data loaded {ct(loaded_at())}")
 
# ----------------------------------------------------------- error state
try:
    cm = load("channel_month")        # Q1 / Q2 grain: year x month x channel
    hc = load("hour_channel")         # Q3
    cr = load("category_revenue")     # Q4
    sp = load("store_performance")    # Q5
    rr = load("return_rate")          # Q6
    wa = load("weekly_anomaly").assign(  # Q7
        week_start=lambda d: pd.to_datetime(d["week_start"])
    )
except Exception:  # noqa: BLE001
    st.error(
        "Could not load the data files in app/data/. Check that all CSV exports "
        "are committed, then click Refresh data. If it keeps failing, ask the "
        "Analytics Engineer to re-export the Gold tables."
    )
    st.stop()
 
# KPI exports are optional: without them the page still renders, with a note.
try:
    km = load("kpi_monthly")   # orders = distinct invoices, year x month x channel
    ky = load("kpi_yearly")    # distinct identified customers per year
except Exception:  # noqa: BLE001
    km = ky = None
 
# ------------------------------------------- filter options come from data
all_years = sorted(int(y) for y in cm["invoice_year"].unique())
present = set(cm["Channel"].unique())
all_channels = [c for c in PREFERRED_CHANNELS if c in present] + sorted(
    present - set(PREFERRED_CHANNELS)
)
year_colors = {str(y): YEAR_PALETTE[i % len(YEAR_PALETTE)] for i, y in enumerate(all_years)}
 
st.sidebar.header("Filters")
years = st.sidebar.multiselect("Year", all_years, default=all_years)
channels = st.sidebar.multiselect("Channel", all_channels, default=all_channels)
st.sidebar.caption(
    "Year drives Charts 1-6. Channel drives Charts 1, 2, 3 and 6. "
    "Charts 4 and 5 have no channel dimension; Chart 7 always shows the full period."
)
 
# ----------------------------------------------------------- empty state
if not years or not channels:
    st.info(
        "Nothing is selected. Choose at least one year and one channel in the "
        "sidebar to see the dashboard."
    )
    st.stop()
 
y0, y1 = min(years), max(years)
compare = y0 != y1  # two or more years selected -> year-over-year comparisons
by_year = cm[cm["invoice_year"].isin(years) & cm["Channel"].isin(channels)]
 
# ------------------------------------------------------------------ KPIs
# Lead with revenue, orders and customers (Session 5 dashboard guidance).
k1, k2, k3, k4 = st.columns(4)
total = by_year["revenue"].sum()
delta = None
if compare:
    r0 = by_year.loc[by_year["invoice_year"] == y0, "revenue"].sum()
    r1 = by_year.loc[by_year["invoice_year"] == y1, "revenue"].sum()
    delta = f"{(r1 - r0) / r0:+.1%} ({y1} vs {y0})"
k1.metric("Net revenue", money(total), delta=delta)
 
if km is not None:
    o = km[km["invoice_year"].isin(years) & km["Channel"].isin(channels)]
    orders = int(o["orders"].sum())
    k2.metric("Orders", f"{orders:,}")
    k3.metric("Avg order value", f"${total / orders:,.2f}" if orders else "n/a")
else:
    k2.metric("Orders", "n/a")
    k3.metric("Avg order value", "n/a")
 
if ky is not None:
    c = ky[ky["invoice_year"].isin(years)].sort_values("invoice_year")
    yrs = " / ".join(str(int(y)) for y in c["invoice_year"])
    vals = " / ".join(f"{int(v):,}" for v in c["customers"])
    k4.metric(f"Customers ({yrs})", vals if len(c) else "n/a",
              help="Distinct identified customers per year; guest checkouts are excluded.")
else:
    k4.metric("Customers", "n/a")
 
if km is None or ky is None:
    st.caption("Order and customer counts are unavailable: kpi_monthly.csv or kpi_yearly.csv "
               "was not found in app/data/.")
else:
    st.caption("Orders = distinct invoices. Customers are counted per year and shown side by side, "
               "because one customer can buy in both years; they do not change with the Channel filter.")
 
st.divider()
 
# ------------------------------------------------- Chart 1 / Chart 2
c1, c2 = st.columns(2)
 
with c1:
    d = by_year.groupby(["Channel", "invoice_year"], as_index=False)["revenue"].sum()
    d["Year"] = d["invoice_year"].astype(str)
    fig = px.bar(
        d, x="Channel", y="revenue", color="Year", barmode="group",
        category_orders={"Channel": all_channels}, color_discrete_map=year_colors,
        labels={"revenue": "Net revenue ($)", "Channel": "Sales channel"},
        title="Chart 1 · Revenue by Channel", template=TEMPLATE,
    )
    ch_tot = d.groupby("Channel")["revenue"].sum()
    top = ch_tot.idxmax()
    text = f"{top} is the largest channel in the current selection at {money(ch_tot[top])} ({ch_tot[top] / ch_tot.sum():.1%} of selected revenue)"
    if compare and len(ch_tot) > 1:
        piv = d.pivot(index="Channel", columns="invoice_year", values="revenue")
        growth = (piv[y1] - piv[y0]) / piv[y0]
        g = growth.idxmax()
        text += f", and {g} grew fastest from {y0} to {y1} ({growth[g]:+.1%})"
    show(fig, text + ".", "retail_gold.retail_analytics (Q1)")
 
with c2:
    d = by_year.groupby(["invoice_year", "invoice_month"], as_index=False)["revenue"].sum()
    d["Year"] = d["invoice_year"].astype(str)
    fig = px.line(
        d, x="invoice_month", y="revenue", color="Year", markers=True,
        color_discrete_map=year_colors,
        labels={"invoice_month": "Month (1 = Jan, 12 = Dec)", "revenue": "Net revenue ($)"},
        title="Chart 2 · Monthly Revenue Trend", template=TEMPLATE,
    )
    fig.update_xaxes(tickmode="linear", tick0=1, dtick=1)
    pk = d.loc[d["revenue"].idxmax()]
    text = f"Revenue peaks in {calendar.month_name[int(pk['invoice_month'])]} {int(pk['invoice_year'])} at {money(pk['revenue'])}"
    if compare:
        m = d.pivot(index="invoice_month", columns="invoice_year", values="revenue").dropna()
        up = int((m[y1] > m[y0]).sum())
        text += f"; {y1} beat {y0} in {up} of {len(m)} months"
    show(fig, text + ".", "retail_gold.retail_analytics (Q2)")
 
# ------------------------------------------------- Chart 3 / Chart 4
c3, c4 = st.columns(2)
 
with c3:
    h = hc[hc["invoice_year"].isin(years) & hc["Channel"].isin(channels)]
    d = h.groupby(["invoice_hour", "Channel"], as_index=False)["revenue"].sum()
    fig = px.line(
        d, x="invoice_hour", y="revenue", color="Channel", markers=True,
        category_orders={"Channel": all_channels}, color_discrete_map=CHANNEL_COLORS,
        labels={"invoice_hour": "Hour of day (0-23)", "revenue": "Net revenue ($)"},
        title="Chart 3 · Hour-of-Day Demand Curve", template=TEMPLATE,
    )
    fig.update_xaxes(tickmode="linear", tick0=0, dtick=2)
    hour_tot = d.groupby("invoice_hour")["revenue"].sum()
    ph = int(hour_tot.idxmax())
    leader = d[d["invoice_hour"] == ph].sort_values("revenue").iloc[-1]["Channel"]
    text = f"Demand peaks at {ph:02d}:00 ({money(hour_tot[ph])} in the selection), led by {leader}"
    if "In-Store" in channels:
        ih = hc.loc[hc["Channel"] == "In-Store", "invoice_hour"]
        text += f"; In-Store only trades from {int(ih.min()):02d}:00 to {int(ih.max()):02d}:00"
    show(fig, text + ".", "retail_gold.retail_analytics (Q3)")
 
with c4:
    d = (cr[cr["invoice_year"].isin(years)].groupby("Category", as_index=False)["revenue"]
         .sum().nlargest(10, "revenue").sort_values("revenue"))
    all_cat = cr[cr["invoice_year"].isin(years)]["revenue"].sum()
    fig = px.bar(
        d, x="revenue", y="Category", orientation="h",
        labels={"revenue": "Net revenue ($)", "Category": "Product category"},
        title="Chart 4 · Top 10 Revenue Categories", template=TEMPLATE,
        color_discrete_sequence=["#1f4e79"],
    )
    best = d.iloc[-1]
    show(
        fig,
        f"{best['Category']} is the top category with {money(best['revenue'])} "
        f"({best['revenue'] / all_cat:.1%} of categorised revenue); the top 10 together "
        f"earn {d['revenue'].sum() / all_cat:.1%}.",
        "retail_gold.retail_analytics (Q4)",
        note="Responds to Year only: this export has no Channel column.",
    )
 
# ------------------------------------------------- Chart 5 / Chart 6
c5, c6 = st.columns(2)
 
with c5:
    s = sp[sp["invoice_year"].isin(years)]
    piv = s.pivot_table(index="Region", columns="StoreType", values="revenue", aggfunc="sum")
    fig = px.imshow(
        piv, text_auto=",.0f", aspect="auto", color_continuous_scale="Blues",
        labels={"x": "Store type", "y": "Region", "color": "Net revenue ($)"},
        title="Chart 5 · Store Performance Heatmap", template=TEMPLATE,
    )
    stack = piv.stack()
    (reg, typ), val = stack.idxmax(), stack.max()
    show(
        fig,
        f"{reg} {typ} stores generate the most revenue ({money(val)}, "
        f"{val / stack.sum():.1%} of the total), while {stack.idxmin()[0]} "
        f"{stack.idxmin()[1]} stores generate the least ({money(stack.min())}).",
        "retail_gold.store_performance (Q5)",
        note="Responds to Year only: store revenue is not split by channel.",
    )
 
with c6:
    if not {"returned_lines", "total_lines"} <= set(rr.columns):
        st.error("Chart 6 needs the returned_lines and total_lines columns in return_rate.csv. "
                 "Ask the Analytics Engineer to re-export it from the Gold layer.")
    else:
        # Filter by Year and Channel first, then pool the counts, so the rate is
        # sum(returned_lines) / sum(total_lines): the same calculation as Q6.
        r = rr[rr["invoice_year"].isin(years) & rr["Channel"].isin(channels)]
        d = r.groupby(["Category", "Channel"], as_index=False)[["returned_lines", "total_lines"]].sum()
        d["return_rate"] = d["returned_lines"] / d["total_lines"]
        piv = d.pivot(index="Category", columns="Channel", values="return_rate")
        piv = piv[[c for c in all_channels if c in piv.columns]]
        fig = px.imshow(
            piv, text_auto=".1%", aspect="auto", zmin=0, zmax=0.25,
            color_continuous_scale="Reds",
            labels={"x": "Sales channel", "y": "Product category", "color": "Return rate"},
            title="Chart 6 · Return Rate Heatmap", template=TEMPLATE,
        )
        fig.update_coloraxes(colorbar_tickformat=".0%")
        stack = piv.stack()
        (cat, chn), val = stack.idxmax(), stack.max()
        ch = d.groupby("Channel")[["returned_lines", "total_lines"]].sum()
        chan_rate = ch["returned_lines"] / ch["total_lines"]
        show(
            fig,
            f"{cat} sold via {chn} has the highest return rate ({val:.1%}), and {chan_rate.idxmax()} "
            f"is the riskiest channel overall ({chan_rate.max():.1%} of its sales lines had a return).",
            "retail_gold.retail_analytics (Q6)",
            note="Return rate = returned sales lines ÷ total sales lines, summed after the Year and "
                 "Channel filters, the same calculation as Q6. Colour scale is capped at 25%.",
        )
 
# --------------------------------------------------------------- Chart 7
st.divider()
w = wa.sort_values("week_start").reset_index(drop=True)
peak = w.loc[w["revenue"].idxmax()]
second = w["revenue"].nlargest(2).iloc[-1]
median = w["revenue"].median()
fig = px.line(
    w, x="week_start", y="revenue", markers=True,
    labels={"week_start": "Week starting (Monday)", "revenue": "Weekly net revenue ($)"},
    title="Chart 7 · Anomaly Highlight: Gifts & Seasonal Weekly Revenue", template=TEMPLATE,
    color_discrete_sequence=["#1f4e79"],
)
fig.update_yaxes(range=[0, peak["revenue"] * 1.15])
# Heavy red arrow: the anomaly.
fig.add_annotation(
    x=peak["week_start"], y=peak["revenue"], xref="x", yref="y",
    text=f"<b>Anomaly: week of {peak['week_start']:%b %d, %Y}</b><br>{money(peak['revenue'])}",
    showarrow=True, arrowhead=3, arrowsize=1.4, arrowwidth=3, arrowcolor=ALERT,
    ax=-170, ay=15, font=dict(color=ALERT, size=13),
    bgcolor="white", bordercolor=ALERT, borderwidth=1.5, borderpad=4,
)
# Light grey-blue arrow: the December peak in the other year(s) - seasonal, not anomalous.
dec = w[(w["week_start"].dt.month == 12) & (w["week_start"].dt.year != peak["week_start"].year)]
if not dec.empty:
    p2 = dec.loc[dec["revenue"].idxmax()]
    fig.add_annotation(
        x=p2["week_start"], y=p2["revenue"], xref="x", yref="y",
        text=f"Peak season {p2['week_start'].year}: week of {p2['week_start']:%b %d}<br>{money(p2['revenue'])}",
        showarrow=True, arrowhead=2, arrowsize=1, arrowwidth=1.5, arrowcolor=QUIET,
        ax=-90, ay=-70, font=dict(color=QUIET, size=12),
        bgcolor="white", bordercolor=QUIET, borderwidth=1, borderpad=3,
    )
text = (
    f"The week of {peak['week_start']:%b %d, %Y} earned {money(peak['revenue'])}, "
    f"{peak['revenue'] / median:.1f}x the median week and {peak['revenue'] / second:.1f}x "
    f"the next-best week"
)
same = w[w["week_start"] == peak["week_start"] + pd.Timedelta(days=364)]
if not same.empty:
    nxt = same.iloc[0]["revenue"]
    text += f"; the same week a year later earned only {money(nxt)} ({(nxt - peak['revenue']) / peak['revenue']:+.0%})"
show(fig, text + ".", "retail_gold.category_trends (Q7)",
     note="Always shows the full period so the anomaly is not hidden by the Year filter. "
          "The grey-blue note marks the recurring December peak season.")
 
# ------------------------------------------------------ quiet footer
st.caption(
    "Data source: Gold-layer exports in app/data/ (retail_gold)  \n"
    "Revenue = net_quantity x UnitPrice, after returns  \n"
    f"Data loaded: {ct(loaded_at())}  \n"
    "ADSP 31011 Group Final Project"
)