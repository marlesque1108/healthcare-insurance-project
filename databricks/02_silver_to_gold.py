# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver to Gold: payer KPIs
# MAGIC De-identified star schema and the measures a health plan runs on. Members appear only as a SHA-256 `member_key`.
# MAGIC
# MAGIC | Gold table | Answers |
# MAGIC | --- | --- |
# MAGIC | `dim_member`, `dim_plan`, `dim_provider`, `fact_member_month`, `fact_claim_line` | Star schema for BI |
# MAGIC | `agg_financials_monthly` | Premium, allowed, paid, PMPM and paid-to-date MLR by plan and month |
# MAGIC | `agg_utilization_monthly` | Admits, ER visits and office visits per 1,000 members |
# MAGIC | `agg_adjudication_monthly` | Paid and denied lines by denial reason (CARC) |
# MAGIC | `lag_triangle`, `ibnr_estimate`, `agg_mlr_annual` | Claims lag, IBNR reserve (chain ladder) and completed MLR |
# MAGIC | `hedis_diabetes_hba1c` | HEDIS-style diabetes HbA1c testing rate |
# MAGIC | `fwa_em_outliers`, `fwa_duplicate_payments`, `fwa_paid_without_eligibility` | Fraud, waste and abuse leads |
# MAGIC | `pa_turnaround_monthly` | Prior authorization volume, approval rate and CMS timeliness |
# MAGIC | `high_cost_claimants` | Members above the stop-loss attachment point |

# COMMAND ----------
# MAGIC %run ./_common

# COMMAND ----------
import pandas as pd

dbutils.widgets.text("plan_year", "2025")
PLAN_YEAR = int(dbutils.widgets.get("plan_year"))
Y0, Y1 = f"{PLAN_YEAR}-01-01", f"{PLAN_YEAR}-12-31"
S = lambda name: spark.table(tbl("silver", name))
G = lambda name: spark.table(tbl("gold", name))
in_year = lambda col: F.col(col).between(F.lit(Y0).cast("date"), F.lit(Y1).cast("date"))
member_key = F.sha2(F.col("member_id"), 256)


def save(df, name):
    write_table(df, "gold", name)
    print(f"{name}: {G(name).count()} rows")

# COMMAND ----------
# MAGIC %md ## Dimensions

# COMMAND ----------
save(S("plans").drop("_ingest_date", "_source_file"), "dim_plan")
save(S("providers").select("npi", "provider_name", "entity_type_code", "specialty", "taxonomy_code", "network_status", "state"),
     "dim_provider")

latest_span = (S("enrollment_spans")
    .withColumn("_rn", F.row_number().over(Window.partitionBy("member_id").orderBy(F.col("coverage_start").desc())))
    .filter("_rn = 1").select("member_id", F.col("plan_id").alias("current_plan_id"), F.col("lob").alias("current_lob")))
icd = S("icd10_codes").select(F.col("icd10_code").alias("dx"), "condition_group")
member_conditions = (S("claims").filter("NOT is_void")
    .select("member_id", F.explode(F.array("dx1", "dx2", "dx3", "dx4")).alias("dx")).filter("dx IS NOT NULL")
    .join(icd, "dx")
    .filter(~F.col("condition_group").isin("Acute", "Injury", "Preventive", "Maternity"))
    .groupBy("member_id")
    .agg(F.countDistinct("condition_group").alias("chronic_condition_count"),
         F.max(F.col("condition_group") == "Diabetes").alias("has_diabetes")))
age = F.floor(F.months_between(F.lit(Y1).cast("date"), "birth_date") / 12)
dim_member = (S("members").join(latest_span, "member_id", "left").join(member_conditions, "member_id", "left")
    .select(member_key.alias("member_key"), "gender", "state", "zip3",
            F.when(age < 18, "0-17").when(age < 35, "18-34").when(age < 50, "35-49").when(age < 65, "50-64")
             .when(age < 75, "65-74").otherwise("75+").alias("age_band"),
            "current_plan_id", "current_lob",
            F.coalesce("chronic_condition_count", F.lit(0)).alias("chronic_condition_count"),
            F.coalesce("has_diabetes", F.lit(False)).alias("has_diabetes")))
save(dim_member, "dim_member")

# COMMAND ----------
# MAGIC %md ## Facts: member months and claim lines

# COMMAND ----------
premium = S("premiums").select("member_id", F.col("coverage_month").alias("month"), "premium_amount")
fact_mm = (S("member_months").filter(in_year("month")).join(premium, ["member_id", "month"], "left")
    .select(member_key.alias("member_key"), "month", "plan_id", "lob", "group_id",
            F.coalesce("premium_amount", F.lit(0)).cast("decimal(12,2)").alias("premium_amount")))
save(fact_mm, "fact_member_month")

hdr = S("claims").filter("NOT is_void").select(
    "claim_id", "claim_version", "claim_type", "bill_type", "member_id", "billing_npi", "rendering_npi",
    "place_of_service", "drg_code", "principal_dx", "statement_from", "received_date")
pay = S("claim_payments").select(
    "claim_id", "claim_version", "line_number", "line_status", "allowed_amount", "deductible_amount", "copay_amount",
    "coinsurance_amount", "paid_amount", "denial_carc", "paid_date")
er_claims = S("claim_lines").filter("revenue_code = '0450'").select("claim_id").distinct().withColumn("has_er_rev", F.lit(True))
proc = S("procedure_codes").select("procedure_code", F.col("service_category").alias("procedure_category"), "is_em")
carc = S("carc_codes").select(F.col("carc_code").alias("denial_carc"), "denial_category")
network = S("providers").select(F.col("npi").alias("billing_npi"), F.col("network_status").alias("billing_network_status"))

lines = (S("claim_lines").select("claim_id", "claim_version", "line_number", "service_date", "procedure_code",
                                  "revenue_code", "units", "billed_amount")
    .join(hdr, ["claim_id", "claim_version"])                                   # drops voided and quarantined claims
    .join(pay, ["claim_id", "claim_version", "line_number"], "left")            # no payment yet = pended
    .join(er_claims, "claim_id", "left").join(proc, "procedure_code", "left")
    .join(carc, "denial_carc", "left").join(network, "billing_npi", "left")
    .withColumn("incurred_date", F.when(F.col("claim_type") == "I", F.col("statement_from")).otherwise(F.col("service_date"))))

# Eligibility on the date of service decides the plan and line of business
spans = S("enrollment_spans").select(F.col("member_id").alias("e_member"), "plan_id", "lob", "group_id",
                                     "coverage_start", "coverage_end")
matched = lines.join(spans, (F.col("member_id") == F.col("e_member")) & (F.col("incurred_date") >= F.col("coverage_start"))
                     & (F.col("incurred_date") <= F.coalesce(F.col("coverage_end"), F.lit("9999-12-31").cast("date"))), "left")
last_plan = (S("enrollment_spans")
    .withColumn("_rn", F.row_number().over(Window.partitionBy("member_id").orderBy(F.col("coverage_start").desc())))
    .filter("_rn = 1").select(F.col("member_id").alias("l_member"), F.col("plan_id").alias("last_plan_id"),
                              F.col("lob").alias("last_lob"), F.col("group_id").alias("last_group_id")))
fact = (matched.join(last_plan, F.col("member_id") == F.col("l_member"), "left")
    .select(
        "claim_id", "claim_version", "line_number", member_key.alias("member_key"), "claim_type", "bill_type",
        "place_of_service", "drg_code", "principal_dx", "procedure_code", "revenue_code", "procedure_category",
        F.coalesce("is_em", F.lit("N")).alias("is_em"), "units",
        F.expr("""CASE WHEN claim_type = 'I' AND bill_type = '0111' THEN 'Inpatient Facility'
                       WHEN claim_type = 'I' AND has_er_rev THEN 'Emergency Facility'
                       WHEN claim_type = 'I' THEN 'Outpatient Facility'
                       WHEN place_of_service = '21' THEN 'Inpatient Professional'
                       WHEN place_of_service = '23' THEN 'Emergency Professional'
                       ELSE 'Professional' END""").alias("service_category"),
        "incurred_date", F.trunc("incurred_date", "month").alias("incurred_month"), "received_date", "paid_date",
        F.trunc("paid_date", "month").alias("paid_month"),
        F.datediff("paid_date", "incurred_date").alias("lag_days"),
        F.months_between(F.trunc("paid_date", "month"), F.trunc("incurred_date", "month")).cast("int").alias("lag_months"),
        "billed_amount", F.coalesce("allowed_amount", F.lit(0)).alias("allowed_amount"),
        F.coalesce("deductible_amount", F.lit(0)).alias("deductible_amount"),
        F.coalesce("copay_amount", F.lit(0)).alias("copay_amount"),
        F.coalesce("coinsurance_amount", F.lit(0)).alias("coinsurance_amount"),
        (F.coalesce("deductible_amount", F.lit(0)) + F.coalesce("copay_amount", F.lit(0))
         + F.coalesce("coinsurance_amount", F.lit(0))).alias("member_cost_share"),
        F.coalesce("paid_amount", F.lit(0)).alias("paid_amount"),
        F.coalesce("line_status", F.lit("PENDED")).alias("line_status"), "denial_carc", "denial_category",
        F.coalesce("plan_id", "last_plan_id").alias("plan_id"), F.coalesce("lob", "last_lob").alias("lob"),
        F.coalesce("group_id", "last_group_id").alias("group_id"),
        F.col("plan_id").isNotNull().alias("eligible_on_service_date"),
        "billing_npi", "rendering_npi", "billing_network_status", F.col("member_id").alias("_member_id")))
save(fact.drop("_member_id"), "fact_claim_line")
fcl = G("fact_claim_line")
paid_in_year = fcl.filter((F.col("line_status") == "PAID") & in_year("incurred_month"))

# COMMAND ----------
# MAGIC %md ## Financials: PMPM and medical loss ratio (paid to date)

# COMMAND ----------
mm = (G("fact_member_month").groupBy("month", "lob", "plan_id")
      .agg(F.count("*").alias("member_months"), F.sum("premium_amount").alias("premium")))
cost = (paid_in_year.groupBy(F.col("incurred_month").alias("month"), "lob", "plan_id")
        .agg(F.sum("allowed_amount").alias("allowed"), F.sum("paid_amount").alias("paid"),
             F.sum("member_cost_share").alias("member_cost_share")))
fin = (mm.join(cost, ["month", "lob", "plan_id"], "left").na.fill(0, ["allowed", "paid", "member_cost_share"])
    .withColumn("pmpm_allowed", F.round(F.col("allowed") / F.col("member_months"), 2))
    .withColumn("pmpm_paid", F.round(F.col("paid") / F.col("member_months"), 2))
    .withColumn("mlr_paid_to_date", F.round(F.col("paid") / F.col("premium"), 4)))
save(fin, "agg_financials_monthly")

# COMMAND ----------
# MAGIC %md ## Utilization per 1,000 members

# COMMAND ----------
mm_lob = G("fact_member_month").groupBy("month", "lob").agg(F.count("*").alias("member_months"))
paid_lines = fcl.filter((F.col("line_status") == "PAID") & in_year("incurred_month"))
util = (paid_lines.groupBy(F.col("incurred_month").alias("month"), "lob").agg(
            F.countDistinct(F.when(F.col("service_category") == "Inpatient Facility", F.col("claim_id"))).alias("ip_admits"),
            F.countDistinct(F.when(F.col("service_category") == "Emergency Professional", F.col("claim_id"))).alias("er_visits"),
            F.sum(F.when(F.col("is_em") == "Y", 1).otherwise(0)).alias("office_visits"))
        .join(mm_lob, ["month", "lob"], "right").na.fill(0, ["ip_admits", "er_visits", "office_visits"]))
for c in ("ip_admits", "er_visits", "office_visits"):
    util = util.withColumn(f"{c}_per_1000", F.round(F.col(c) / F.col("member_months") * 12000, 1))
save(util, "agg_utilization_monthly")

# COMMAND ----------
# MAGIC %md ## Adjudication and denials (by the month the claim was processed)

# COMMAND ----------
adj = (fcl.filter("line_status IN ('PAID', 'DENIED')")
    .groupBy(F.col("paid_month").alias("adjudication_month"), "lob", "line_status", "denial_carc", "denial_category")
    .agg(F.count("*").alias("lines"), F.sum("billed_amount").alias("billed_amount"), F.sum("paid_amount").alias("paid_amount")))
save(adj, "agg_adjudication_monthly")

# COMMAND ----------
# MAGIC %md ## Claims lag, IBNR (chain ladder) and completed MLR
# MAGIC Claims for recent months are not all paid yet. The lag triangle shows how paid dollars build up month by month
# MAGIC after the service month; chain-ladder development factors estimate what is still **incurred but not reported (IBNR)**.

# COMMAND ----------
as_of_month = fcl.agg(F.max("paid_month")).first()[0]
tri = (paid_in_year.groupBy("lob", "incurred_month", "lag_months").agg(F.sum("paid_amount").alias("paid"))
       .withColumn("cumulative_paid", F.sum("paid").over(Window.partitionBy("lob", "incurred_month").orderBy("lag_months"))))
save(tri, "lag_triangle")

pdf = G("lag_triangle").toPandas()
rows = []
for lob, t in pdf.groupby("lob"):
    t = t.assign(paid=t["paid"].astype(float))
    cum = (t.pivot_table(index="incurred_month", columns="lag_months", values="paid", aggfunc="sum")
           .fillna(0).sort_index(axis=1).cumsum(axis=1))
    ages = {m: (as_of_month.year - m.year) * 12 + as_of_month.month - m.month for m in cum.index}
    max_age = max(ages.values())
    cum = cum.reindex(columns=range(0, max_age + 1)).ffill(axis=1).fillna(0)
    factors = {}
    for k in range(max_age):            # age-to-age factor k -> k+1, from months observed at both ages
        rows_k = [m for m in cum.index if ages[m] >= k + 1]
        num, den = cum.loc[rows_k, k + 1].sum(), cum.loc[rows_k, k].sum()
        factors[k] = float(num / den) if den else 1.0
    for m in cum.index:
        a = ages[m]
        cdf = 1.0
        for k in range(a, max_age):
            cdf *= factors[k]
        paid_to_date = float(cum.loc[m, a])
        rows.append((lob, m, a, round(paid_to_date, 2), round(cdf, 4), round(1 / cdf, 4),
                     round(paid_to_date * cdf, 2), round(paid_to_date * (cdf - 1), 2)))
ibnr = spark.createDataFrame(pd.DataFrame(rows, columns=[
    "lob", "incurred_month", "development_months", "paid_to_date", "development_factor", "completion_pct",
    "estimated_incurred", "ibnr"]))
save(ibnr, "ibnr_estimate")

MLR_MINIMUM = {"Commercial": 0.80, "Medicare Advantage": 0.85, "Medicaid": 0.85}
prem_lob = G("fact_member_month").groupBy("lob").agg(F.sum("premium_amount").alias("premium"),
                                                     F.count("*").alias("member_months"))
mlr = (G("ibnr_estimate").groupBy("lob").agg(F.sum("paid_to_date").alias("paid_to_date"), F.sum("ibnr").alias("ibnr"),
                                             F.sum("estimated_incurred").alias("estimated_incurred"))
    .join(prem_lob, "lob")
    .withColumn("mlr_paid_to_date", F.round(F.col("paid_to_date") / F.col("premium"), 4))
    .withColumn("mlr_completed", F.round(F.col("estimated_incurred") / F.col("premium"), 4))
    .withColumn("mlr_minimum", F.create_map(*[x for k, v in MLR_MINIMUM.items() for x in (F.lit(k), F.lit(v))])[F.col("lob")])
    .withColumn("below_minimum", F.col("mlr_completed") < F.col("mlr_minimum")))
save(mlr, "agg_mlr_annual")

# COMMAND ----------
# MAGIC %md ## Quality: diabetes HbA1c testing (HEDIS-style, simplified)
# MAGIC Denominator: members aged 18-74 on 31 December, enrolled at least 11 of 12 months, with a diabetes diagnosis (E10/E11) on a claim
# MAGIC in the year. Numerator: an HbA1c test (CPT 83036 or 83037) in the year.

# COMMAND ----------
enrolled = (G("fact_member_month").groupBy("member_key")
            .agg(F.count("*").alias("months"), F.max_by("lob", "month").alias("lob")).filter("months >= 11"))
year_claims = (S("claims").filter((~F.col("is_void")) & in_year("statement_from"))
               .withColumn("member_key", member_key))
diabetic = (year_claims.select("member_key", F.explode(F.array("dx1", "dx2", "dx3", "dx4")).alias("dx"))
            .filter(F.col("dx").rlike("^E1[01]")).select("member_key").distinct())
adults = G("dim_member").filter(F.col("age_band").isin("18-34", "35-49", "50-64", "65-74")).select("member_key")
tested = (fcl.filter(F.col("procedure_code").isin("83036", "83037") & in_year("incurred_date"))
          .select("member_key").distinct().withColumn("tested", F.lit(1)))
hedis = (enrolled.join(diabetic, "member_key").join(adults, "member_key").join(tested, "member_key", "left")
    .groupBy("lob").agg(F.count("*").alias("denominator"), F.sum(F.coalesce("tested", F.lit(0))).alias("numerator"))
    .withColumn("rate", F.round(F.col("numerator") / F.col("denominator"), 4)))
save(hedis, "hedis_diabetes_hba1c")

# COMMAND ----------
# MAGIC %md ## Fraud, waste and abuse leads

# COMMAND ----------
em = (fcl.filter((F.col("line_status") == "PAID") & F.col("procedure_code").isin("99212", "99213", "99214", "99215")
                 & (F.col("claim_type") == "P") & (F.col("place_of_service").isin("11", "10")))
      .groupBy("rendering_npi").agg(F.count("*").alias("em_lines"),
                                    F.avg(F.when(F.col("procedure_code") == "99215", 1).otherwise(0)).alias("pct_99215"))
      .filter("em_lines >= 30")
      .join(G("dim_provider").select(F.col("npi").alias("rendering_npi"), "provider_name", "specialty"), "rendering_npi"))
peer = Window.partitionBy("specialty")
em = (em.withColumn("peer_avg_pct_99215", F.avg("pct_99215").over(peer))
        .withColumn("peer_std", F.stddev("pct_99215").over(peer))
        .withColumn("z_score", F.round((F.col("pct_99215") - F.col("peer_avg_pct_99215")) / F.col("peer_std"), 2))
        .withColumn("flagged", F.col("z_score") > 3)
        .withColumn("pct_99215", F.round("pct_99215", 4)).withColumn("peer_avg_pct_99215", F.round("peer_avg_pct_99215", 4))
        .drop("peer_std"))
save(em, "fwa_em_outliers")

dup_keys = ["member_key", "rendering_npi", "incurred_date", "procedure_code", "revenue_code", "billed_amount"]
dups = (fcl.filter("line_status = 'PAID'")
    .groupBy(*dup_keys).agg(F.countDistinct("claim_id").alias("claim_count"), F.collect_set("claim_id").alias("claim_ids"),
                            F.sum("paid_amount").alias("paid_total"), F.max("paid_amount").alias("paid_once"))
    .filter("claim_count > 1")
    .withColumn("overpayment", F.col("paid_total") - F.col("paid_once"))
    .withColumn("claim_ids", F.concat_ws(",", F.array_sort("claim_ids"))))
save(dups, "fwa_duplicate_payments")

save(fcl.filter("line_status = 'PAID' AND NOT eligible_on_service_date")
        .select("claim_id", "line_number", "member_key", "incurred_date", "procedure_code", "paid_amount", "plan_id", "lob"),
     "fwa_paid_without_eligibility")

# COMMAND ----------
# MAGIC %md ## Prior authorization turnaround
# MAGIC CMS timeframes (Interoperability and Prior Authorization rule, from 2026): 72 hours for urgent and 7 calendar days for standard requests.

# COMMAND ----------
pa = (S("prior_auths")
    .withColumn("limit_hours", F.when(F.col("request_type") == "URGENT", 72).otherwise(168))
    .groupBy(F.trunc("received_ts", "month").alias("month"), "request_type", "service_type")
    .agg(F.count("*").alias("requests"),
         F.sum(F.when(F.col("decision") == "APPROVED", 1).otherwise(0)).alias("approved"),
         F.sum(F.when(F.col("decision") == "DENIED", 1).otherwise(0)).alias("denied"),
         F.round(F.avg("turnaround_hours"), 1).alias("avg_turnaround_hours"),
         F.sum(F.when(F.col("turnaround_hours") <= F.col("limit_hours"), 1).otherwise(0)).alias("on_time")))
save(pa, "pa_turnaround_monthly")

# COMMAND ----------
# MAGIC %md ## High-cost claimants (stop-loss)

# COMMAND ----------
STOP_LOSS_ATTACHMENT = 50000
hcc = (paid_in_year.groupBy("member_key", "lob")
    .agg(F.sum("allowed_amount").alias("allowed"), F.sum("paid_amount").alias("paid"))
    .filter(F.col("allowed") >= STOP_LOSS_ATTACHMENT)
    .join(G("dim_member").select("member_key", "age_band", "chronic_condition_count"), "member_key", "left"))
save(hcc, "high_cost_claimants")

# COMMAND ----------
# MAGIC %md ## Headline check

# COMMAND ----------
display(spark.sql(f"""
  SELECT lob, member_months, ROUND(premium, 0) AS premium, ROUND(paid_to_date, 0) AS paid_to_date, ROUND(ibnr, 0) AS ibnr,
         mlr_paid_to_date, mlr_completed, mlr_minimum
  FROM {tbl('gold', 'agg_mlr_annual')} ORDER BY lob"""))
