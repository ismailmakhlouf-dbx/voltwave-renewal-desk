"""Web quote-form leads with NO customer_id (identity-resolution source). ALL DATA IS SYNTHETIC.
Name/email/phone variants of existing customers plus 15,000 new prospects. A ground-truth crosswalk is
written separately so match precision/recall can be measured."""
from pyspark.sql import functions as F

from synth_entities import FIRST, LAST, VEHICLES, pick, u


def write_leads(spark, cust, ROOT):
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
