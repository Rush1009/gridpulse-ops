from __future__ import annotations

import sqlite3

import pandas as pd
import plotly.express as px
import streamlit as st

from gridpulse.pipeline import DB_PATH, generate_events, run_pipeline

st.set_page_config(page_title="GridPulse Ops", page_icon="⚡", layout="wide")
st.markdown("""<style>
.stApp{background:#08121d;color:#e7f0f4}.block-container{max-width:1450px;padding-top:2rem}
[data-testid="stMetric"]{background:linear-gradient(145deg,#112635,#0c1a27);border:1px solid #1e3d49;padding:18px;border-radius:14px}
.hero{padding:25px 30px;border-radius:18px;background:linear-gradient(110deg,#123b3b,#122a3d 55%,#26224a);border:1px solid #28585a;margin-bottom:18px}
.muted{color:#a7bdc7}.pill{color:#75e4bc;font-weight:700;letter-spacing:.13em;font-size:.78rem}
</style>""",unsafe_allow_html=True)
st.markdown('<div class="hero"><div class="pill">GRIDPULSE OPS · GRID RELIABILITY LAKEHOUSE</div><h1>See the grid between the intervals.</h1><div class="muted">A replay-safe smart meter and outage pipeline for feeder-level reliability operations.</div></div>',unsafe_allow_html=True)

with st.sidebar:
    st.title("GridPulse Ops")
    st.caption("Synthetic telemetry · local lakehouse demo")
    if st.button("▶ Run fresh interval batch",type="primary",use_container_width=True):
        with st.spinner("Generating telemetry and refreshing reliability marts…"):
            result=run_pipeline(generate_events())
        st.success(f"Run {result['run_id']} complete")
    if st.button("↻ Replay same batch",use_container_width=True):
        batch=generate_events(); run_pipeline(batch); result=run_pipeline(batch)
        st.info(f"Replay complete · {result['duplicates']} duplicate events ignored")
    st.divider()
    st.markdown("**Pipeline layers**\n\n`01` Bronze event log\n\n`02` Contract gates\n\n`03` Meter + grid silver\n\n`04` Feeder-day reliability mart")

if not DB_PATH.exists():
    with st.spinner("Seeding the synthetic meter fleet…"):
        run_pipeline()
try:
    db=sqlite3.connect(DB_PATH)
    daily=pd.read_sql_query("SELECT * FROM feeder_daily ORDER BY service_date,feeder_id",db)
    readings=pd.read_sql_query("SELECT * FROM meter_readings",db)
    outages=pd.read_sql_query("SELECT * FROM grid_events ORDER BY started_at DESC",db)
    quarantine=pd.read_sql_query("SELECT event_id,event_type,reason,quarantined_at FROM quarantine ORDER BY quarantined_at DESC",db)
    runs=pd.read_sql_query("SELECT * FROM run_ledger ORDER BY started_at DESC LIMIT 8",db)
    db.close()
except Exception as exc:
    st.error(f"Unable to read the local warehouse: {exc}"); st.stop()

energy=float(daily.energy_kwh.sum()) if not daily.empty else 0
peak=float(daily.peak_kw.max()) if not daily.empty else 0
outage_mins=float(daily.outage_minutes.sum()) if not daily.empty else 0
late=int(daily.late_readings.sum()) if not daily.empty else 0
c1,c2,c3,c4=st.columns(4)
c1.metric("Energy delivered",f"{energy:,.0f} kWh")
c2.metric("Peak feeder load",f"{peak:,.1f} kW")
c3.metric("Recorded outage time",f"{outage_mins:,.0f} min")
c4.metric("Late intervals",f"{late:,}",help="Arrived more than 30 minutes after interval end")

left,right=st.columns([1.35,1])
with left:
    st.subheader("Feeder energy by service day")
    if daily.empty: st.info("Run the pipeline to populate the reliability mart.")
    else:
        fig=px.line(daily,x="service_date",y="energy_kwh",color="feeder_id",markers=True,template="plotly_dark",color_discrete_sequence=["#65dfbf","#76c8eb","#c299fb","#f2bd62"])
        fig.update_layout(paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",margin=dict(l=5,r=5,t=8,b=8),height=335,legend_title="Feeder")
        st.plotly_chart(fig,use_container_width=True)
with right:
    st.subheader("Outage minutes by feeder")
    if daily.empty: st.info("No feeder mart yet.")
    else:
        outage_chart=daily.groupby("feeder_id",as_index=False).outage_minutes.sum()
        fig=px.bar(outage_chart,x="feeder_id",y="outage_minutes",color="feeder_id",template="plotly_dark",color_discrete_sequence=["#65dfbf","#76c8eb","#c299fb","#f2bd62"])
        fig.update_layout(paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",showlegend=False,margin=dict(l=5,r=5,t=8,b=8),height=335)
        st.plotly_chart(fig,use_container_width=True)

tab1,tab2,tab3=st.tabs(["Reliability review","Pipeline runs","Data contract"])
with tab1:
    st.markdown("Use coverage gaps, high-load days, late telemetry, and outage records to prioritize operational review. Signals are descriptive; they do not control grid equipment.")
    if not daily.empty:
        st.dataframe(daily.sort_values(["coverage_pct","peak_kw"],ascending=[True,False]),use_container_width=True,hide_index=True)
    with st.expander(f"Quarantined events ({len(quarantine)})"):
        st.dataframe(quarantine,use_container_width=True,hide_index=True)
    with st.expander(f"Accepted outage events ({len(outages)})"):
        st.dataframe(outages,use_container_width=True,hide_index=True)
with tab2:
    st.dataframe(runs,use_container_width=True,hide_index=True)
with tab3:
    st.markdown("Readings use a 30-minute interval grain and kWh values; feeder and meter references are synthetic. Event IDs are replay keys. Timestamps are timezone-aware ISO strings, and late arrival is calculated against the interval event time.")
    st.dataframe(pd.DataFrame([{"field":"event_id","type":"string","rule":"Unique stable replay key"},{"field":"interval_start","type":"ISO timestamp","rule":"UTC; 00 or 30 minute alignment"},{"field":"kwh","type":"number","rule":"0 to 25 kWh per 30-minute interval"},{"field":"feeder_id","type":"string","rule":"Synthetic feeder identifier"}]),use_container_width=True,hide_index=True)
st.caption("Portfolio demonstration with generated telemetry only. No utility customer data, live grid telemetry, or control commands are used.")
