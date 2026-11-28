"""Lakebase (Postgres) access for the Renewal Desk app: OAuth credential minted for the app service
principal, connection cached ~40 min, plus a small query helper. ALL DATA IS SYNTHETIC."""
import os

import pandas as pd
import psycopg
import streamlit as st
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()


@st.cache_resource(ttl=2400)
def pg():
    ep = os.environ.get("LAKEBASE_ENDPOINT", "projects/voltwave-renewals/branches/production/endpoints/primary")
    token = w.postgres.generate_database_credential(endpoint=ep).token
    host = os.environ.get("PGHOST") or w.postgres.get_endpoint(name=ep).status.hosts.host
    conn = psycopg.connect(host=host, port=int(os.environ.get("PGPORT", "5432")),
                           dbname=os.environ.get("PGDATABASE", "databricks_postgres"), user=os.environ.get("PGUSER") or w.current_user.me().user_name, password=token,
                           sslmode="require", autocommit=True)
    with conn.cursor() as cur:  # app-owned OLTP schema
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
