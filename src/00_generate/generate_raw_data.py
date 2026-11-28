# Databricks serverless job task (spark_python_task)
"""
Voltwave Energy & EV Leasing - synthetic raw data generator. ALL DATA IS SYNTHETIC (fictional company,
people, vehicles, tariffs; emails on reserved *.example domains).

Lands raw source-system extracts in a UC volume, messy on purpose (duplicates, bad emails, null ids,
mixed phone formats, sensor glitches):
  crm/customers (CSV) | energy/accounts | leasing/leases | telemetry/charging (by session_date)
  engagement/events | support/chats | marketing/web_leads (batch=leads, no customer_id)
Entities live in synth_entities.py, latent churn drivers in synth_leases.py, leads in synth_leads.py.

Args: --catalog <catalog> [--customers 120000] [--batch initial|incremental|leads] [--root <path>]
"""
import argparse
import inspect
import os
import sys

from pyspark.sql import SparkSession, functions as F

# serverless spark_python_task exec()s this file without __file__; the code object still knows its path
sys.path.insert(0, os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename)))
from synth_entities import build_customers, pick, raw_crm, raw_energy, u  # noqa: E402
from synth_leads import write_leads  # noqa: E402
from synth_leases import build_leases  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--catalog", required=True)
p.add_argument("--customers", type=int, default=120000)
p.add_argument("--batch", default="initial", choices=["initial", "incremental", "leads"])
p.add_argument("--root", default=None, help="override landing path (default: the voltwave_landing.raw volume)")
args = p.parse_args()

spark = SparkSession.builder.getOrCreate()
CAT = args.catalog
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.voltwave_landing COMMENT 'Voltwave raw landing zone (synthetic)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.voltwave_landing.raw COMMENT 'Raw source-system extracts (synthetic)'")
ROOT = args.root or f"/Volumes/{CAT}/voltwave_landing/raw"
TODAY = spark.sql("SELECT current_date() d").first().d
print(f"Generating Voltwave synthetic data as of {TODAY} into {ROOT} (batch={args.batch})")

cust = build_customers(spark, args.customers, TODAY)
leases = build_leases(cust, TODAY)
crm_all, energy = raw_crm(cust), raw_energy(cust)
lease_out = leases.select("lease_id", "customer_id", "vehicle_model", "monthly_cost_gbp", "term_months",
                          "start_date", "end_date", "status", "renewal_outcome")


def explode_n(df, ncol, label):
    """One row per latent event, timestamped inside the 90 days before ref_date."""
    return (df.withColumn("i", F.explode(F.sequence(F.lit(1), F.greatest(F.col(ncol), F.lit(1)))))
            .where(F.col(ncol) >= F.col("i"))
            .withColumn("event_ts", F.expr("timestampadd(SECOND, -cast(60 + 7776000 * 0.999 * (abs(xxhash64(lease_id, i, '"
                                           + label + "')) % 1000003) / 1000003.0 AS INT), timestamp(ref_date))")))


base = leases.select("lease_id", "customer_id", "ref_date", "n_home", "n_public", "n_app_opens", "n_competitor_views",
                     "n_complaints", "n_renewal_views", "has_chat", "chat_negative", "on_smart_tariff")
home = explode_n(base, "n_home", "h").withColumn("charge_type", F.lit("home"))
pub = explode_n(base, "n_public", "p").withColumn("charge_type", F.lit("public"))
sessions = (home.unionByName(pub)
            .select(F.concat("lease_id", F.lit("-"), F.col("charge_type").substr(1, 1), F.col("i").cast("string")).alias("session_id"),
                    "customer_id", "lease_id", F.col("event_ts").alias("started_at"), "charge_type",
                    F.round(F.when(F.col("charge_type") == "home", 8 + u("lease_id", "i", F.lit("k")) * 40)
                            .otherwise(12 + u("lease_id", "i", F.lit("k")) * 50), 2).alias("kwh"),
                    (((F.col("charge_type") == "home") & F.col("on_smart_tariff")) | (u("lease_id", "i", F.lit("op")) < 0.25)).alias("off_peak"),
                    F.round(F.when(F.col("charge_type") == "public", 0.79).otherwise(0.24) * (0.9 + u("lease_id", "i", F.lit("pr")) * 0.2), 3).alias("price_per_kwh_gbp"))
            .withColumn("session_date", F.to_date("started_at")))
# ~0.3% telemetry glitches (negative kWh) for the pipeline to quarantine
sessions = sessions.withColumn("kwh", F.when(u("session_id", F.lit("glitch")) < 0.003, F.lit(-1.0)).otherwise(F.col("kwh")))

ev_parts = [explode_n(base, ncol, etype).withColumn("event_type", F.lit(etype)).withColumn("channel", F.lit(ch))
            for ncol, etype, ch in [("n_app_opens", "app_open", "app"), ("n_competitor_views", "competitor_price_check", "web"),
                                    ("n_complaints", "complaint_logged", "contact_centre"), ("n_renewal_views", "renewal_offer_view", "app")]]
events = ev_parts[0]
for e in ev_parts[1:]:
    events = events.unionByName(e)
events = events.select(F.concat("lease_id", F.lit("-"), F.substring("event_type", 1, 3), F.col("i").cast("string")).alias("event_id"),
                       "customer_id", F.col("event_ts").alias("event_ts"), "event_type", "channel")

NEG = ["Third time I've had to chase the public charging refund. Honestly thinking about leaving when my lease ends.",
       "The home charger keeps dropping offline and nobody has fixed it. Really disappointed.",
       "Your renewal quote is way higher than what a competitor offered me. Why should I stay?",
       "Billing is a mess - I was charged twice for the same month on my lease.",
       "Public charging is costing me a fortune, I didn't expect this when I took the car."]
NEU = ["Can you confirm when my lease end date is?", "How do I add a second driver to my lease?",
       "What are my options at the end of my contract?", "Can I change my monthly payment date?"]
POS = ["Love the car and the smart tariff saves me loads, thanks for the quick help!",
       "Charger installer was brilliant, really impressed with the service.",
       "Thanks for sorting my query so fast, very happy with Voltwave."]
chats = (base.where("has_chat")
         .select(F.concat(F.lit("CH"), F.substring("lease_id", 3, 9)).alias("chat_id"), "customer_id",
                 F.expr("timestamp(ref_date) - INTERVAL 20 DAYS").alias("chat_ts"),
                 F.when(F.col("chat_negative"), pick(NEG, u("lease_id", F.lit("nt"))))
                 .when(u("lease_id", F.lit("pz")) < 0.4, pick(POS, u("lease_id", F.lit("pt"))))
                 .otherwise(pick(NEU, u("lease_id", F.lit("zt")))).alias("transcript")))

if args.batch == "leads":
    write_leads(spark, cust, ROOT)
elif args.batch == "incremental":
    # second landing: more telemetry for active leases only (shows Auto Loader picking up new files)
    sessions = (sessions.where(F.col("lease_id").endswith("1")).limit(20000)
                .withColumn("session_id", F.concat("session_id", F.lit("-inc")))
                .withColumn("started_at", F.expr("current_timestamp() - INTERVAL 2 HOURS"))
                .withColumn("session_date", F.current_date()))
    sessions.write.mode("append").partitionBy("session_date").json(f"{ROOT}/telemetry/charging")
    print(f"incremental telemetry rows written: {sessions.count()}")
else:
    crm_all.repartition(4).write.mode("overwrite").option("header", True).csv(f"{ROOT}/crm/customers")
    energy.repartition(2).write.mode("overwrite").json(f"{ROOT}/energy/accounts")
    lease_out.repartition(2).write.mode("overwrite").json(f"{ROOT}/leasing/leases")
    sessions.repartition("session_date").write.mode("overwrite").partitionBy("session_date").json(f"{ROOT}/telemetry/charging")
    events.repartition(8).write.mode("overwrite").json(f"{ROOT}/engagement/events")
    chats.repartition(1).write.mode("overwrite").json(f"{ROOT}/support/chats")
    print("=== RAW LANDING SUMMARY (rows written) ===")
    for name, df in [("crm/customers (incl. dups/bad/null)", crm_all), ("energy/accounts", energy),
                     ("leasing/leases", lease_out), ("telemetry/charging", sessions),
                     ("engagement/events", events), ("support/chats", chats)]:
        print(f"{name:40s} {df.count():>10,}")
    print("=== GROUND TRUTH (historical leases) ===")
    leases.where("status='ended'").groupBy("renewal_outcome").count().orderBy("renewal_outcome").show()
    leases.where("status='ended'").groupBy("persona").agg(F.round(F.avg(F.when(F.col("renewal_outcome") == "churned", 1).otherwise(0)), 3).alias("churn_rate"), F.count("*").alias("n")).orderBy("persona").show()
