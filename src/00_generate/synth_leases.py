"""Voltwave synthetic leases with latent 90-day behaviour and a churn outcome. ALL DATA IS SYNTHETIC.
Churn (non-renewal) is drawn from the same latent drivers that generate charging, app and support events,
so the downstream model has real signal to learn (plus noise)."""
from pyspark.sql import functions as F

from synth_entities import VEHICLES, by_persona, pick, u


def build_leases(cust, TODAY):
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
              .withColumn("ref_date", F.when(F.col("is_active"), F.lit(TODAY)).otherwise(F.col("end_date"))))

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
              .withColumn("chat_negative", F.col("has_chat") & (u("lease_id", F.lit("neg")) < 0.25 + 0.5 * F.least(F.col("n_complaints"), F.lit(1)))))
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
    return leases.withColumn("status", F.when(F.col("is_active"), F.lit("active")).otherwise(F.lit("ended")))
