# Databricks serverless job task (spark_python_task)
"""
Voltwave Energy & EV Leasing - synthetic raw data generator.

ALL DATA IS SYNTHETIC. Fictional company, people, vehicles and tariffs.
Emails use reserved *.example domains. Prices/costs are illustrative.

Writes six raw source-system extracts into a Unity Catalog volume, the way
they would land from operational systems (messy, duplicated, mixed formats):

  /Volumes/<catalog>/voltwave_landing/raw/
    crm/customers/            CSV   - CRM export, ~4% duplicate/updated rows, messy casing/phones
    energy/accounts/          JSON  - energy supply accounts + tariff
    leasing/leases/           JSON  - lease contracts (ended leases carry renewal_outcome)
    telemetry/charging/       JSON  - charging sessions, partitioned by session_date
    engagement/events/        JSON  - app / web / email / quote events
    support/chats/            JSON  - support chat transcripts (free text)

Churn (non-renewal) is generated from latent drivers that also generate the
events, so the downstream model can learn real signal (plus noise).

Args: --catalog <catalog> [--customers 120000] [--batch initial|incremental]
"""
import argparse
from pyspark.sql import SparkSession, functions as F

p = argparse.ArgumentParser()
p.add_argument("--catalog", required=True)
p.add_argument("--customers", type=int, default=120000)
p.add_argument("--batch", default="initial", choices=["initial", "incremental", "leads"])
args = p.parse_args()

spark = SparkSession.builder.getOrCreate()
CAT = args.catalog
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.voltwave_landing COMMENT 'Voltwave raw landing zone (synthetic)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.voltwave_landing.raw COMMENT 'Raw source-system extracts (synthetic)'")
ROOT = f"/Volumes/{CAT}/voltwave_landing/raw"
TODAY = spark.sql("SELECT current_date() d").first().d
print(f"Generating Voltwave synthetic data as of {TODAY} into {ROOT} (batch={args.batch})")


def u(*cols):
    """Deterministic uniform [0,1) from a hash of the given columns."""
    return (F.abs(F.xxhash64(*cols)) % F.lit(1000003)) / F.lit(1000003.0)


def pick(arr, ucol):
    return F.element_at(F.array(*[F.lit(x) for x in arr]), (ucol * len(arr)).cast("int") + 1)


FIRST = ["Oliver", "Amelia", "Noah", "Isla", "Leo", "Ava", "Arthur", "Mia", "Oscar", "Ivy", "Theo", "Freya",
         "Harry", "Grace", "Jack", "Sophia", "Aisha", "Mohammed", "Priya", "Daniel", "Chloe", "Ethan", "Zara", "Ruby"]
LAST = ["Smith", "Jones", "Taylor", "Brown", "Williams", "Wilson", "Johnson", "Davies", "Patel", "Robinson",
        "Wright", "Thompson", "Evans", "Walker", "White", "Roberts", "Green", "Hall", "Khan", "Lewis", "Clarke"]
REGIONS = ["London", "South East", "South West", "Midlands", "North West", "North East", "Yorkshire", "Scotland", "Wales"]
DOMAINS = ["mail.example", "post.example", "inbox.example", "hello.example"]
# persona: (share, smart_tariff_p, energy_cust_p, off_street_p, public_share_mu, app_mu, cost_band)
PERSONAS = {
    "commuter_lessee":       (0.30, 0.35, 0.55, 0.70, 0.35, 10, 420),
    "family_lessee":         (0.20, 0.40, 0.60, 0.85, 0.20, 8, 520),
    "eco_early_adopter":     (0.15, 0.70, 0.80, 0.80, 0.15, 16, 470),
    "price_sensitive":       (0.20, 0.15, 0.35, 0.45, 0.55, 5, 380),
    "salary_sacrifice_staff": (0.15, 0.30, 0.45, 0.65, 0.30, 7, 450),
}
VEHICLES = [("Lumen Mini", 299), ("Aurora Hatch", 349), ("Volta Saloon", 429), ("Kestrel SUV", 519),
            ("Ridge Estate", 479), ("Nova Coupe", 589)]

# ---------------------------------------------------------------- customers
n = args.customers
cust = spark.range(1, n + 1).withColumnRenamed("id", "n")
cust = cust.withColumn("customer_id", F.format_string("VW%07d", "n"))
cum, expr = 0.0, None
for name, (share, *_rest) in PERSONAS.items():
    cum += share
    cond = u("customer_id", F.lit("persona")) < F.lit(cum)
    expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
cust = cust.withColumn("persona", expr.otherwise(F.lit("commuter_lessee")))


def by_persona(idx):
    e = None
    for name, vals in PERSONAS.items():
        c = F.col("persona") == name
        e = F.when(c, F.lit(vals[idx])) if e is None else e.when(c, F.lit(vals[idx]))
    return e


cust = (cust
        .withColumn("first_name", pick(FIRST, u("customer_id", F.lit("fn"))))
        .withColumn("last_name", pick(LAST, u("customer_id", F.lit("ln"))))
        .withColumn("region", pick(REGIONS, u("customer_id", F.lit("rg"))))
        .withColumn("postcode_district", F.concat(pick(["N", "E", "SE", "SW", "W", "BS", "M", "LS", "B", "G", "CF", "NE"],
                                                       u("customer_id", F.lit("pc"))),
                                                  ((u("customer_id", F.lit("pd")) * 20).cast("int") + 1).cast("string")))
        .withColumn("email", F.lower(F.concat_ws("", F.col("first_name"), F.lit("."), F.col("last_name"),
                                                 (u("customer_id", F.lit("en")) * 999).cast("int").cast("string"),
                                                 F.lit("@"), pick(DOMAINS, u("customer_id", F.lit("dm"))))))
        .withColumn("phone", F.concat(F.lit("+447"), F.lpad((u("customer_id", F.lit("ph")) * 999999999).cast("long").cast("string"), 9, "0")))
        .withColumn("signup_date", F.date_sub(F.lit(TODAY), (365 + u("customer_id", F.lit("sd")) * 2200).cast("int")))
        .withColumn("off_street_parking", u("customer_id", F.lit("os")) < by_persona(3))
        .withColumn("marketing_consent", u("customer_id", F.lit("mc")) < 0.82)
        .withColumn("age_band", pick(["18-24", "25-34", "35-44", "45-54", "55-64", "65+"], u("customer_id", F.lit("ab")) ** 0.8))
        .withColumn("is_energy_customer", u("customer_id", F.lit("ec")) < by_persona(2))
        .withColumn("on_smart_tariff", F.col("is_energy_customer") & (u("customer_id", F.lit("st")) < by_persona(1) / by_persona(2) * 0.95))
        )

# ---------------------------------------------------------------- leases
# every customer has 1 active lease; ~45% also have 1 ended (historical) lease with a known outcome
leases = (cust.select("customer_id", "persona", "off_street_parking", "on_smart_tariff", "is_energy_customer")
          .withColumn("k", F.explode(F.when(u("customer_id", F.lit("hist")) < 0.45, F.array(F.lit(0), F.lit(1))).otherwise(F.array(F.lit(1)))))
          .withColumn("lease_id", F.concat(F.lit("LS"), F.substring(F.col("customer_id"), 3, 7), F.col("k").cast("string")))
          .withColumn("is_active", F.col("k") == 1))
vidx = (u("lease_id", F.lit("veh")) * len(VEHICLES)).cast("int")
leases = (leases
          .withColumn("vehicle_model", F.element_at(F.array(*[F.lit(v[0]) for v in VEHICLES]), vidx + 1))
          .withColumn("base_cost", F.element_at(F.array(*[F.lit(v[1]) for v in VEHICLES]), vidx + 1))
          .withColumn("monthly_cost_gbp", F.round(F.col("base_cost") * (0.85 + u("lease_id", F.lit("cst")) * 0.4), 2))
          .withColumn("term_months", pick([24, 36, 48], u("lease_id", F.lit("term"))).cast("int"))
          .withColumn("end_date", F.when(F.col("is_active"),
                                         F.date_add(F.lit(TODAY), (1 + u("lease_id", F.lit("end")) * 720).cast("int")))
                      .otherwise(F.date_sub(F.lit(TODAY), (30 + u("lease_id", F.lit("end")) * 690).cast("int"))))
          .withColumn("start_date", F.add_months(F.col("end_date"), -F.col("term_months")))
          .withColumn("ref_date", F.when(F.col("is_active"), F.lit(TODAY)).otherwise(F.col("end_date")))
          )

# latent 90-day behaviour before ref_date (drives both events and the outcome)
pub_mu = by_persona(4)
app_mu = by_persona(5)
leases = (leases
          .withColumn("n_sessions", (8 + u("lease_id", F.lit("ns")) * 22).cast("int"))
          .withColumn("public_share", F.least(F.lit(0.95), F.greatest(F.lit(0.02),
                      pub_mu + (u("lease_id", F.lit("psh")) - 0.5) * 0.5 + F.when(~F.col("off_street_parking"), 0.25).otherwise(0.0)
                      - F.when(F.col("on_smart_tariff"), 0.10).otherwise(0.0))))
          .withColumn("n_public", (F.col("n_sessions") * F.col("public_share")).cast("int"))
          .withColumn("n_home", F.col("n_sessions") - F.col("n_public"))
          .withColumn("n_app_opens", (app_mu * (0.3 + u("lease_id", F.lit("app")) * 1.4)).cast("int"))
          .withColumn("n_competitor_views", F.when(u("lease_id", F.lit("cvq")) < F.when(F.col("persona") == "price_sensitive", 0.55).otherwise(0.22),
                                                   (1 + u("lease_id", F.lit("cvn")) * 4).cast("int")).otherwise(0))
          .withColumn("n_complaints", F.when(u("lease_id", F.lit("cpq")) < 0.12, (1 + u("lease_id", F.lit("cpn")) * 3).cast("int")).otherwise(0))
          .withColumn("n_renewal_views", F.when(F.col("is_active") & (F.datediff("end_date", F.lit(TODAY)) > 180), 0)
                      .otherwise((u("lease_id", F.lit("rv")) * 4).cast("int")))
          .withColumn("has_chat", u("lease_id", F.lit("chat")) < 0.15 + 0.25 * F.least(F.col("n_complaints"), F.lit(1)))
          .withColumn("chat_negative", F.col("has_chat") & (u("lease_id", F.lit("neg")) < 0.25 + 0.5 * F.least(F.col("n_complaints"), F.lit(1))))
          )
logit = (F.lit(-0.9)
         + F.when(F.col("on_smart_tariff"), -1.4).otherwise(0.0)
         + F.when(F.col("is_energy_customer"), -0.5).otherwise(0.0)
         + 1.8 * F.col("public_share")
         + 0.45 * F.col("n_complaints")
         + 0.40 * F.col("n_competitor_views")
         + F.when(F.col("monthly_cost_gbp") > 480, 0.6).otherwise(0.0)
         - 0.06 * F.least(F.col("n_app_opens"), F.lit(25))
         + F.when(F.col("persona") == "price_sensitive", 0.5).when(F.col("persona") == "salary_sacrifice_staff", -0.4).otherwise(0.0)
         + F.when(F.col("chat_negative"), 0.8).otherwise(0.0)
         + 0.35 * F.col("n_renewal_views") * -1
         + (u("lease_id", F.lit("noise")) - 0.5) * 1.6)
leases = leases.withColumn("p_churn", 1 / (1 + F.exp(-logit)))
leases = leases.withColumn("renewal_outcome", F.when(F.col("is_active"), F.lit(None).cast("string"))
                           .when(u("lease_id", F.lit("outc")) < F.col("p_churn"), F.lit("churned")).otherwise(F.lit("renewed")))
leases = leases.withColumn("status", F.when(F.col("is_active"), F.lit("active")).otherwise(F.lit("ended")))

# ---------------------------------------------------------------- write: CRM (messy CSV with duplicates)
crm = cust.select("customer_id", "first_name", "last_name", "email", "phone", "region", "postcode_district",
                  "age_band", "signup_date", "off_street_parking", "marketing_consent",
                  F.expr("timestamp(signup_date)").alias("updated_at"))
dups = (crm.where(u("customer_id", F.lit("dup")) < 0.04)
        .withColumn("first_name", F.upper("first_name"))
        .withColumn("email", F.concat(F.lit("  "), F.upper("email"), F.lit(" ")))
        .withColumn("phone", F.regexp_replace("phone", r"^\+44", "0"))
        .withColumn("updated_at", F.expr("updated_at + INTERVAL 400 DAYS")))
bad = (crm.where(u("customer_id", F.lit("bad")) < 0.01)
       .withColumn("email", F.regexp_replace("email", "@", " at "))
       .withColumn("updated_at", F.expr("updated_at - INTERVAL 10 DAYS")))
nulls = crm.limit(300).withColumn("customer_id", F.lit(None).cast("string"))
crm_all = crm.unionByName(dups).unionByName(bad).unionByName(nulls)
crm_all = crm_all.withColumn("phone", F.when(u("email", F.lit("pf")) < 0.3,
                                             F.regexp_replace("phone", r"^\+447(\d{3})(\d{6})$", "07$1 $2")).otherwise(F.col("phone")))

# ---------------------------------------------------------------- write: energy accounts
energy = (cust.where("is_energy_customer")
          .select(F.concat(F.lit("EA"), F.substring("customer_id", 3, 7)).alias("account_id"), "customer_id",
                  F.when(F.col("on_smart_tariff"), F.lit("voltwave_ev_smart"))
                  .otherwise(pick(["voltwave_flex", "voltwave_fixed_12m"], u("customer_id", F.lit("tf")))).alias("tariff_code"),
                  (u("customer_id", F.lit("sm")) < 0.88).alias("smart_meter"),
                  F.date_sub("signup_date", -30).alias("supply_start_date"),
                  F.round(180 + u("customer_id", F.lit("kwh")) * 420, 1).alias("avg_monthly_kwh")))

lease_out = leases.select("lease_id", "customer_id", "vehicle_model", "monthly_cost_gbp", "term_months",
                          "start_date", "end_date", "status", "renewal_outcome")

# ---------------------------------------------------------------- events (exploded from latent counts)
def explode_n(df, ncol, label):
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
# ~0.3% telemetry glitches (negative/huge kWh) for the pipeline to quarantine
sessions = sessions.withColumn("kwh", F.when(u("session_id", F.lit("glitch")) < 0.003, F.lit(-1.0)).otherwise(F.col("kwh")))

ev_parts = []
for ncol, etype, ch in [("n_app_opens", "app_open", "app"), ("n_competitor_views", "competitor_price_check", "web"),
                        ("n_complaints", "complaint_logged", "contact_centre"), ("n_renewal_views", "renewal_offer_view", "app")]:
    ev_parts.append(explode_n(base, ncol, etype).withColumn("event_type", F.lit(etype)).withColumn("channel", F.lit(ch)))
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

def write_leads():
    """Web quote-form leads: NO customer_id. Name/email/phone variants of existing customers plus new
    prospects. This is the identity-resolution source (CustomerLake Identity Project). A ground-truth
    crosswalk is written separately so match quality can be measured."""
    known = cust.where(u("customer_id", F.lit("lead")) < 0.40).select("customer_id", "first_name", "last_name", "email", "phone", "postcode_district")
    known = known.withColumn("k", F.explode(F.when(u("customer_id", F.lit("l2")) < 0.3, F.array(F.lit(1), F.lit(2))).otherwise(F.array(F.lit(1)))))
    v = u("customer_id", "k", F.lit("var"))
    nick = F.create_map(*[F.lit(x) for kv in [("Oliver", "Ollie"), ("Daniel", "Dan"), ("Mohammed", "Mo"), ("Sophia", "Sophie"),
                                               ("Theo", "Theodore"), ("Harry", "Harold"), ("Jack", "Jake"), ("Amelia", "Millie")] for x in kv])
    full = (F.when(v < 0.25, F.concat_ws(", ", F.upper("last_name"), "first_name"))
            .when(v < 0.40, F.concat_ws(" ", F.coalesce(F.element_at(nick, F.col("first_name")), F.col("first_name")), "last_name"))
            .when(v < 0.55, F.lower(F.concat_ws(" ", "first_name", "last_name")))
            .otherwise(F.concat_ws(" ", "first_name", "last_name")))
    em = (F.when(v < 0.15, F.regexp_replace("email", r"\.", ""))                                  # dots dropped
          .when(v < 0.30, F.regexp_replace("email", "@", "+quote@"))                               # plus-tag
          .when(v < 0.40, F.regexp_replace("email", r"example$", "exmaple"))                        # typo
          .when(v < 0.50, F.lit(None).cast("string"))                                              # no email
          .otherwise(F.upper("email")))
    ph = (F.when(v > 0.85, F.lit(None).cast("string"))
          .when(v > 0.6, F.regexp_replace("phone", r"^\+447(\d{3})(\d{6})$", "07$1 $2"))
          .otherwise(F.col("phone")))
    known_leads = known.select(F.concat(F.lit("WL"), F.substring("customer_id", 3, 7), F.col("k").cast("string")).alias("lead_id"),
                               "customer_id", full.alias("full_name"), em.alias("email_address"), ph.alias("phone_number"),
                               "postcode_district")
    prospects = (spark.range(1, 15001).withColumn("customer_id", F.lit(None).cast("string"))
                 .withColumn("lead_id", F.format_string("WLP%07d", "id"))
                 .withColumn("full_name", F.concat_ws(" ", pick(FIRST, u("id", F.lit("pf"))), pick(LAST, u("id", F.lit("pl")))))
                 .withColumn("email_address", F.lower(F.concat_ws("", F.col("full_name"), (u("id", F.lit("pe")) * 99).cast("int").cast("string"), F.lit("@new.example"))))
                 .withColumn("email_address", F.regexp_replace("email_address", " ", "."))
                 .withColumn("phone_number", F.concat(F.lit("+447"), F.lpad((u("id", F.lit("pp")) * 999999999).cast("long").cast("string"), 9, "0")))
                 .withColumn("postcode_district", F.lit("N1")).drop("id"))
    leads = known_leads.unionByName(prospects.select(*known_leads.columns))
    leads = leads.withColumn("submitted_at", F.expr("timestamp(current_date()) - make_dt_interval(cast(abs(xxhash64(lead_id)) % 300 AS INT))")) \
                 .withColumn("vehicle_interest", pick([v_[0] for v_ in VEHICLES], u("lead_id", F.lit("vi"))))
    leads.drop("customer_id").repartition(2).write.mode("overwrite").json(f"{ROOT}/marketing/web_leads")
    leads.select("lead_id", "customer_id").write.mode("overwrite").option("header", True).csv(f"{ROOT}/_ground_truth/web_lead_crosswalk")
    print(f"web leads written: {leads.count():,} (matchable to a customer: {known_leads.count():,}; new prospects: 15,000)")


if args.batch == "leads":
    write_leads()
elif args.batch == "incremental":
    # second landing: one more day of telemetry for active leases only (shows Auto Loader picking up new files)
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
