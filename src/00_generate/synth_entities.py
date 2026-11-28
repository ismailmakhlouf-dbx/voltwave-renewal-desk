"""Voltwave synthetic entities: customers (+ messy CRM and energy extracts). ALL DATA IS SYNTHETIC.
Deterministic: every random draw is a hash of an id, so re-runs reproduce the same people."""
from pyspark.sql import functions as F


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


def by_persona(idx):
    e = None
    for name, vals in PERSONAS.items():
        c = F.col("persona") == name
        e = F.when(c, F.lit(vals[idx])) if e is None else e.when(c, F.lit(vals[idx]))
    return e


def build_customers(spark, n, TODAY):
    cust = spark.range(1, n + 1).withColumnRenamed("id", "n")
    cust = cust.withColumn("customer_id", F.format_string("VW%07d", "n"))
    cum, expr = 0.0, None
    for name, (share, *_rest) in PERSONAS.items():
        cum += share
        cond = u("customer_id", F.lit("persona")) < F.lit(cum)
        expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
    cust = cust.withColumn("persona", expr.otherwise(F.lit("commuter_lessee")))
    return (cust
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
            .withColumn("on_smart_tariff", F.col("is_energy_customer") & (u("customer_id", F.lit("st")) < by_persona(1) / by_persona(2) * 0.95)))


def raw_crm(cust):
    """Messy CRM CSV: ~4% re-keyed duplicates, ~1% invalid emails, 300 null ids, mixed phone formats."""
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
    return crm_all.withColumn("phone", F.when(u("email", F.lit("pf")) < 0.3,
                                              F.regexp_replace("phone", r"^\+447(\d{3})(\d{6})$", "07$1 $2")).otherwise(F.col("phone")))


def raw_energy(cust):
    return (cust.where("is_energy_customer")
            .select(F.concat(F.lit("EA"), F.substring("customer_id", 3, 7)).alias("account_id"), "customer_id",
                    F.when(F.col("on_smart_tariff"), F.lit("voltwave_ev_smart"))
                    .otherwise(pick(["voltwave_flex", "voltwave_fixed_12m"], u("customer_id", F.lit("tf")))).alias("tariff_code"),
                    (u("customer_id", F.lit("sm")) < 0.88).alias("smart_meter"),
                    F.date_sub("signup_date", -30).alias("supply_start_date"),
                    F.round(180 + u("customer_id", F.lit("kwh")) * 420, 1).alias("avg_monthly_kwh")))
