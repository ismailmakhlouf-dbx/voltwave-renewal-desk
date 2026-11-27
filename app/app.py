"""
Voltwave Renewal Desk - Databricks App (Streamlit).

Surface for the retention team. ALL DATA IS SYNTHETIC.
  - Renewal queue:   read from Lakebase (Postgres) synced table voltwave.renewal_desk  (operational serving)
  - Customer view:   risk, reasons, Gen AI drafted message, live what-if re-score via Model Serving
  - Decisions:       agent approves / edits / rejects -> written to Lakebase app.offer_decisions (OLTP write-back)
  - Ask Genie:       natural-language questions over the governed gold tables (Genie Agent)
"""
import os
import time
import uuid

import pandas as pd
import psycopg
import streamlit as st
from databricks.sdk import WorkspaceClient

st.set_page_config(page_title="Voltwave Renewal Desk", page_icon="⚡", layout="wide")
w = WorkspaceClient()
ENDPOINT = os.environ.get("SERVING_ENDPOINT", "voltwave-renewal-risk")
GENIE_SPACE = os.environ.get("GENIE_SPACE_ID", "")
SYNC_SCHEMA = os.environ.get("SYNC_SCHEMA", "voltwave_serving")

FEATURES = ["monthly_cost_gbp", "term_months", "tenure_days", "sessions_90d", "public_sessions_90d",
            "public_share_90d", "kwh_90d", "public_spend_gbp_90d", "off_peak_share_90d", "app_opens_90d",
            "competitor_checks_90d", "complaints_90d", "renewal_offer_views_90d", "chats_90d", "negative_chats_90d",
            "off_street_parking", "is_energy_customer", "on_smart_ev_tariff",
            "region", "age_band", "vehicle_model", "tariff_code"]
NBA_LABEL = {"service_recovery_call": "Service recovery call", "smart_ev_tariff_bundle": "Smart EV tariff bundle",
             "public_charging_credit": "Public charging credit", "loyalty_price_match": "Loyalty price match",
             "standard_renewal_offer": "Standard renewal offer"}


# ------------------------------------------------------------------ Lakebase connection (OAuth token, refreshed)
@st.cache_resource(ttl=2400)
def pg():
    ep = os.environ.get("LAKEBASE_ENDPOINT", "projects/voltwave-renewals/branches/production/endpoints/primary")
    token = w.postgres.generate_database_credential(endpoint=ep).token
    host = os.environ.get("PGHOST") or w.postgres.get_endpoint(name=ep).status.hosts.host
    conn = psycopg.connect(host=host, port=int(os.environ.get("PGPORT", "5432")),
                           dbname=os.environ.get("PGDATABASE", "databricks_postgres"), user=os.environ.get("PGUSER") or w.current_user.me().user_name, password=token,
                           sslmode="require", autocommit=True)
    with conn.cursor() as cur:  # app-owned OLTP schema (created by the app service principal)
        cur.execute("CREATE SCHEMA IF NOT EXISTS app")
        cur.execute("""CREATE TABLE IF NOT EXISTS app.offer_decisions (
            decision_id UUID PRIMARY KEY, lease_id TEXT NOT NULL, decision TEXT NOT NULL,
            final_message TEXT, risk_score DOUBLE PRECISION, what_if_score DOUBLE PRECISION,
            next_best_action TEXT, agent TEXT, decided_at TIMESTAMPTZ DEFAULT now())""")
    return conn


def q(sql, params=None):
    with pg().cursor() as cur:
        cur.execute(sql, params or ())
        cols = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def score(records):
    resp = w.serving_endpoints.query(name=ENDPOINT, dataframe_records=records)
    return [p[1] if isinstance(p, list) else p for p in resp.predictions]


st.title("⚡ Voltwave Renewal Desk")
st.caption("Synthetic demo · Lakeflow → Unity Catalog → ML + Gen AI → Lakebase → this app · Genie for ad-hoc questions")

tab_q, tab_c, tab_d, tab_g = st.tabs(["Renewal queue", "Customer & offer", "Decisions log", "Ask Genie"])

# ------------------------------------------------------------------ 1. queue
with tab_q:
    kpi = q(f"""SELECT count(*) FILTER (WHERE days_to_lease_end <= 180) AS ending_180,
                       count(*) FILTER (WHERE days_to_lease_end <= 180 AND risk_band IN ('high','critical')) AS at_risk_180,
                       round(sum(monthly_cost_gbp*12) FILTER (WHERE days_to_lease_end <= 180 AND risk_band IN ('high','critical'))::numeric, 0) AS arr_at_risk,
                       count(*) FILTER (WHERE draft_message IS NOT NULL) AS drafted
                FROM {SYNC_SCHEMA}.renewal_desk""").iloc[0]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Leases ending ≤180 days", f"{int(kpi.ending_180):,}")
    c2.metric("High / critical risk", f"{int(kpi.at_risk_180):,}")
    c3.metric("Annual lease revenue at risk", f"£{float(kpi.arr_at_risk or 0)/1e6:.1f}m")
    c4.metric("AI-drafted offers ready", f"{int(kpi.drafted):,}")
    f1, f2, f3 = st.columns(3)
    regions = ["All"] + q(f"SELECT DISTINCT region FROM {SYNC_SCHEMA}.renewal_desk ORDER BY 1").region.tolist()
    region = f1.selectbox("Region", regions)
    bands = f2.multiselect("Risk band", ["critical", "high", "medium", "low"], default=["critical", "high"])
    horizon = f3.slider("Lease ends within (days)", 30, 365, 180, 30)
    where = ["days_to_lease_end <= %s", "risk_band = ANY(%s)"]
    params = [horizon, bands or ["critical"]]
    if region != "All":
        where.append("region = %s")
        params.append(region)
    queue = q(f"""SELECT lease_id, region, vehicle_model, days_to_lease_end, round(risk_score::numeric,3) AS risk_score,
                         risk_band, next_best_action, top_reasons, (draft_message IS NOT NULL) AS ai_draft
                  FROM {SYNC_SCHEMA}.renewal_desk WHERE {' AND '.join(where)}
                  ORDER BY risk_score DESC LIMIT 200""", params)
    st.dataframe(queue, use_container_width=True, hide_index=True)
    st.caption(f"Served from Lakebase (Postgres) · {len(queue)} rows · source table voltwave_gold.renewal_desk")

# ------------------------------------------------------------------ 2. customer
with tab_c:
    default_ids = q(f"""SELECT lease_id FROM {SYNC_SCHEMA}.renewal_desk WHERE draft_message IS NOT NULL
                        ORDER BY risk_score DESC LIMIT 50""").lease_id.tolist()
    lease_id = st.selectbox("Lease", default_ids)
    r = q(f"SELECT * FROM {SYNC_SCHEMA}.renewal_desk WHERE lease_id = %s", [lease_id]).iloc[0]
    a, b = st.columns([1, 1])
    with a:
        st.subheader(f"{lease_id} · {r.vehicle_model} · {r.region}")
        st.metric("Renewal risk (P not renewing)", f"{r.risk_score:.0%}", help=f"model v{r.model_version}, band {r.risk_band}")
        st.write(f"**Lease ends in** {int(r.days_to_lease_end)} days · **£{r.monthly_cost_gbp:.0f}/month**")
        st.write(f"**Why:** {r.top_reasons}")
        st.write(f"**Next best action:** {NBA_LABEL.get(r.next_best_action, r.next_best_action)}")
        st.markdown("**What-if (live Model Serving call)**")
        wi_smart = st.checkbox("Move to smart EV tariff bundle", value=bool(r.on_smart_ev_tariff))
        wi_public = st.slider("Public charging share", 0.0, 1.0, float(r.public_share_90d), 0.05)
        wi_complaint = st.checkbox("Complaint resolved (clear complaints)", value=False)
        BOOLS, CATS = ("off_street_parking", "is_energy_customer", "on_smart_ev_tariff"), ("region", "age_band", "vehicle_model", "tariff_code")
        rec = {k: (int(bool(r[k])) if k in BOOLS else str(r[k]) if k in CATS else float(r[k])) for k in FEATURES}
        wi = dict(rec, public_share_90d=float(wi_public))
        if wi_smart:
            wi.update(on_smart_ev_tariff=1, is_energy_customer=1, tariff_code="voltwave_ev_smart")
        if wi_complaint:
            wi.update(complaints_90d=0.0, negative_chats_90d=0.0)
        if st.button("Re-score with model endpoint"):
            t0 = time.time()
            base_s, wi_s = score([rec, wi])
            st.session_state["wi"] = (base_s, wi_s, time.time() - t0)
        if "wi" in st.session_state:
            base_s, wi_s, lat = st.session_state["wi"]
            st.metric("What-if risk", f"{wi_s:.0%}", delta=f"{(wi_s - base_s) * 100:+.1f} pts", delta_color="inverse")
            st.caption(f"endpoint {ENDPOINT} · {lat * 1000:.0f} ms round trip")
    with b:
        st.markdown("**Gen AI drafted message** (edit before sending)")
        msg = st.text_area("Message", value=r.draft_message or "", height=260, label_visibility="collapsed")
        agent = st.text_input("Agent", value="retention.agent@voltwave.example")
        d1, d2 = st.columns(2)
        for btn, decision in ((d1, "approved"), (d2, "rejected")):
            if btn.button(decision.capitalize(), key=decision, use_container_width=True):
                wi_val = st.session_state.get("wi", (None, None, None))[1]
                with pg().cursor() as cur:
                    cur.execute("""INSERT INTO app.offer_decisions (decision_id, lease_id, decision, final_message, risk_score,
                                   what_if_score, next_best_action, agent) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                                [str(uuid.uuid4()), lease_id, decision, msg, float(r.risk_score), wi_val, r.next_best_action, agent])
                st.success(f"Decision '{decision}' saved to Lakebase (app.offer_decisions)")

# ------------------------------------------------------------------ 3. decisions
with tab_d:
    st.dataframe(q("SELECT decided_at, lease_id, decision, next_best_action, round(risk_score::numeric,3) AS risk, "
                   "round(what_if_score::numeric,3) AS what_if, agent FROM app.offer_decisions ORDER BY decided_at DESC LIMIT 100"),
                 use_container_width=True, hide_index=True)
    st.caption("OLTP write-back in Lakebase. Decisions feed campaign measurement (offer → renewal).")

# ------------------------------------------------------------------ 4. Genie
with tab_g:
    st.write("Ask the **Voltwave Renewals** Genie Agent about the governed gold tables.")
    examples = ["Which regions have the most high-risk leases ending in the next 90 days?",
                "What share of at-risk lessees are not on the smart EV tariff?",
                "Average public charging spend for churned vs renewed historical leases"]
    qtext = st.text_input("Question", value=examples[0])
    if st.button("Ask Genie") and GENIE_SPACE:
        with st.spinner("Genie is thinking..."):
            msg = w.genie.start_conversation_and_wait(space_id=GENIE_SPACE, content=qtext)
        for att in msg.attachments or []:
            if att.text:
                st.markdown(att.text.content)
            if att.query:
                st.code(att.query.query, language="sql")
                res = w.genie.get_message_attachment_query_result(GENIE_SPACE, msg.conversation_id, msg.id, att.attachment_id)
                sr = res.statement_response
                cols = [c.name for c in sr.manifest.schema.columns]
                st.dataframe(pd.DataFrame(sr.result.data_array or [], columns=cols), hide_index=True)
