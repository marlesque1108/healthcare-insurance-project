# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze to Silver
# MAGIC Turns the raw payer files in bronze into clean, typed, de-duplicated tables in `hip.silver`:
# MAGIC
# MAGIC | Silver table | From | Key payer logic |
# MAGIC | --- | --- | --- |
# MAGIC | `members` | 834 demographics | PHI minimised: no names, SSN, street, phone; ZIP cut to 3 digits |
# MAGIC | `enrollment_spans`, `member_months` | 834 enrollment | resent records removed; spans expanded to one row per member per month |
# MAGIC | `claims`, `claim_lines` | 837 (flattened) | only the **latest version** of each claim (frequency 7 replaces, 8 voids) |
# MAGIC | `claim_payments` | 835 remittance | latest adjudication per claim line; must balance |
# MAGIC | `prior_auths` | 278 | turnaround hours calculated |
# MAGIC | `premiums`, `providers`, reference codes | finance, master data | typed |
# MAGIC
# MAGIC Every table passes data-quality rules first. Results go to `hip.ops.dq_results`; failing rows go to `silver/_quarantine/`.

# COMMAND ----------
# MAGIC %run ./_common

# COMMAND ----------
# MAGIC %md ## Helpers

# COMMAND ----------
def npi_valid_sql(col: str) -> str:
    """Luhn check of a National Provider Identifier, as a SQL expression (prefix 80840 + 10 digits)."""
    d = f"cast(substr(concat('80840', {col}), p, 1) AS INT)"
    return (f"({col} RLIKE '^[0-9]{{10}}$' AND aggregate(sequence(1, 15), 0, (acc, p) -> acc + "
            f"CASE WHEN (15 - p) % 2 = 1 THEN CASE WHEN {d} * 2 > 9 THEN {d} * 2 - 9 ELSE {d} * 2 END ELSE {d} END) % 10 = 0)")


def money(col: str):
    return F.col(col).cast("decimal(12,2)")


def latest_version(df: DataFrame, keys: list) -> DataFrame:
    """Keep only the highest claim_version for each key (adjusted claims replace earlier versions)."""
    w = Window.partitionBy(*keys).orderBy(F.col("claim_version").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

# COMMAND ----------
# MAGIC %md ## Reference data (full refresh every load)

# COMMAND ----------
reference = {"plans": "plans.csv", "employer_groups": "employer_groups.csv", "procedure_codes": "procedure_codes.csv",
             "icd10_codes": "icd10_codes.csv", "drg_codes": "drg_codes.csv", "carc_codes": "carc_codes.csv",
             "pos_codes": "pos_codes.csv", "revenue_codes": "revenue_codes.csv", "bill_types": "bill_types.csv"}
numeric = {"plans": {"deductible": "decimal(12,2)", "oop_max": "decimal(12,2)", "copay_pcp": "decimal(12,2)",
                     "copay_specialist": "decimal(12,2)", "copay_er": "decimal(12,2)", "copay_ip_admit": "decimal(12,2)",
                     "coinsurance": "decimal(5,2)", "oon_coinsurance": "decimal(5,2)"},
           "procedure_codes": {"medicare_rate": "decimal(12,2)"}, "drg_codes": {"relative_weight": "decimal(6,3)"}}
for name, file in reference.items():
    df = read_bronze("reference", file)
    for col, typ in numeric.get(name, {}).items():
        df = df.withColumn(col, F.col(col).cast(typ))
    write_table(df, "silver", name)
    print(f"{name}: {df.count()} rows")

providers = read_bronze("reference", "providers.csv").withColumn("effective_date", F.to_date("effective_date"))
providers = apply_dq("providers", providers, {"npi_valid": npi_valid_sql("npi")})
merge_table(providers, "silver", "providers", ["npi"])

# COMMAND ----------
# MAGIC %md ## Members and eligibility (834)

# COMMAND ----------
members = (read_bronze("enrollment", "member_demographics.csv")
    .select("member_id", "subscriber_id", "relationship_code", F.to_date("birth_date").alias("birth_date"),
            "gender", "state", F.substring("zip", 1, 3).alias("zip3"), "_ingest_date", "_source_file"))
# Dropped on purpose (minimum necessary): first/last name, SSN, street address, city, phone.
members = apply_dq("members", members, {
    "pk_not_null": "member_id IS NOT NULL",
    "birth_not_future": "birth_date <= current_date()",
    "gender_valid": "gender IN ('M', 'F', 'U')"})
merge_table(members.dropDuplicates(["member_id"]), "silver", "members", ["member_id"])

raw_spans = read_bronze("enrollment", "enrollment_834.csv")
spans = (raw_spans
    .select("member_id", "subscriber_id", "group_id", "plan_id", "lob",
            F.to_date("coverage_start").alias("coverage_start"), F.to_date("coverage_end").alias("coverage_end"),
            "maintenance_type_code", "maintenance_reason_code", F.to_date("file_date").alias("file_date"),
            "_ingest_date", "_source_file")
    .dropDuplicates(["member_id", "plan_id", "coverage_start", "coverage_end"])   # 834 full files resend records
    .withColumn("span_id", F.sha2(F.concat_ws("|", "member_id", "plan_id", "coverage_start"), 256)))
print(f"enrollment: {raw_spans.count()} rows received, {spans.count()} unique spans")
spans = apply_dq("enrollment_spans", spans, {
    "member_not_null": "member_id IS NOT NULL",
    "plan_not_null": "plan_id IS NOT NULL",
    "span_valid": "coverage_end IS NULL OR coverage_end >= coverage_start"})
merge_table(spans, "silver", "enrollment_spans", ["span_id"])

# Member months: one row per member per covered month, up to the month of the latest 834 file.
as_of = spark.table(tbl("silver", "enrollment_spans")).agg(F.max("file_date")).first()[0]
member_months = (spark.table(tbl("silver", "enrollment_spans"))
    .withColumn("first_month", F.trunc("coverage_start", "month"))
    .withColumn("last_month", F.trunc(F.coalesce("coverage_end", F.lit(as_of)), "month"))
    .withColumn("month", F.explode(F.expr("sequence(first_month, last_month, interval 1 month)")))
    .select("member_id", "month", "plan_id", "lob", "group_id"))
write_table(member_months, "silver", "member_months")
print(f"member_months: {member_months.count()} rows (as of {as_of})")

# COMMAND ----------
# MAGIC %md ## Claims (837) - latest version only

# COMMAND ----------
raw_hdr = read_bronze("claims", "claim_header.csv").withColumn("claim_version", F.col("claim_version").cast("int"))
claims = (latest_version(raw_hdr, ["claim_id"])
    .select("claim_id", "claim_version", "frequency_code", "claim_type", "bill_type", "member_id", "billing_npi",
            "rendering_npi", "place_of_service", "admission_type", "discharge_status", "drg_code",
            "dx1", "dx2", "dx3", "dx4", F.to_date("statement_from").alias("statement_from"),
            F.to_date("statement_to").alias("statement_to"), F.to_date("received_date").alias("received_date"),
            money("total_billed").alias("total_billed"), "_ingest_date", "_source_file")
    .withColumn("is_void", F.col("frequency_code") == "8")
    .withColumn("principal_dx", F.when(F.length("dx1") > 3, F.concat(F.substring("dx1", 1, 3), F.lit("."), F.expr("substring(dx1, 4)")))
                                 .otherwise(F.col("dx1"))))
print(f"claim headers: {raw_hdr.count()} versions received, {claims.count()} claims after keeping the latest version")
claims = apply_dq("claims", claims, {
    "pk_not_null": "claim_id IS NOT NULL",
    "member_not_null": "member_id IS NOT NULL",
    "dx_present": "dx1 IS NOT NULL",
    "dx_format": "dx1 IS NULL OR dx1 RLIKE '^[A-TV-Z][0-9][0-9A-Z][0-9A-Z]{0,4}$'",
    "dates_valid": "statement_to >= statement_from",
    "rendering_npi_valid": npi_valid_sql("rendering_npi")})
merge_table(claims, "silver", "claims", ["claim_id"])

latest = latest_version(raw_hdr, ["claim_id"]).select("claim_id", "claim_version")
lines = (read_bronze("claims", "claim_line.csv").withColumn("claim_version", F.col("claim_version").cast("int"))
    .join(latest, ["claim_id", "claim_version"])
    .select("claim_id", "claim_version", F.col("line_number").cast("int").alias("line_number"),
            F.to_date("service_date").alias("service_date"), "procedure_code", "modifier", "revenue_code",
            F.col("units").cast("int").alias("units"), money("billed_amount").alias("billed_amount"),
            "_ingest_date", "_source_file")
    .withColumn("line_id", F.concat_ws("-", "claim_id", "line_number")))
lines = apply_dq("claim_lines", lines, {
    "billed_not_negative": "billed_amount >= 0",
    "units_positive": "units > 0",
    "service_coded": "procedure_code IS NOT NULL OR revenue_code IS NOT NULL"})
merge_table(lines, "silver", "claim_lines", ["line_id"])

# COMMAND ----------
# MAGIC %md ## Payments (835 remittance) - latest adjudication per claim line

# COMMAND ----------
pay = (latest_version(read_bronze("remittance", "remittance_835.csv").withColumn("claim_version", F.col("claim_version").cast("int")),
                      ["claim_id", "line_number"])
    .select("claim_id", "claim_version", F.col("line_number").cast("int").alias("line_number"), "line_status",
            money("billed_amount").alias("billed_amount"), money("allowed_amount").alias("allowed_amount"),
            money("deductible_amount").alias("deductible_amount"), money("copay_amount").alias("copay_amount"),
            money("coinsurance_amount").alias("coinsurance_amount"), money("paid_amount").alias("paid_amount"),
            "denial_carc", "adjustment_group", F.to_date("paid_date").alias("paid_date"), "payment_method",
            "payment_trace", "_ingest_date", "_source_file")
    .withColumn("line_id", F.concat_ws("-", "claim_id", "line_number")))
pay = apply_dq("claim_payments", pay, {
    "status_valid": "line_status IN ('PAID', 'DENIED', 'VOID')",
    "payment_balances": "line_status <> 'PAID' OR abs(allowed_amount - deductible_amount - copay_amount - coinsurance_amount - paid_amount) < 0.01",
    "paid_within_allowed": "paid_amount <= allowed_amount"})
merge_table(pay, "silver", "claim_payments", ["line_id"])

# COMMAND ----------
# MAGIC %md ## Prior authorizations (278) and premiums

# COMMAND ----------
auths = (read_bronze("utilization_mgmt", "prior_auth_278.csv")
    .withColumn("received_ts", F.to_timestamp("received_ts"))
    .withColumn("decision_ts", F.to_timestamp("decision_ts"))
    .withColumn("valid_from", F.to_date("valid_from")).withColumn("valid_to", F.to_date("valid_to"))
    .withColumn("turnaround_hours", F.round((F.unix_timestamp("decision_ts") - F.unix_timestamp("received_ts")) / 3600, 1)))
auths = apply_dq("prior_auths", auths, {
    "pk_not_null": "auth_id IS NOT NULL",
    "decision_valid": "decision IN ('APPROVED', 'DENIED', 'PENDED')",
    "decided_after_received": "decision_ts >= received_ts"})
merge_table(auths, "silver", "prior_auths", ["auth_id"])

premiums = (read_bronze("finance", "premium_billing.csv")
    .withColumn("coverage_month", F.to_date("coverage_month"))
    .withColumn("premium_amount", money("premium_amount"))
    .withColumn("premium_id", F.concat_ws("-", "member_id", "coverage_month")))
premiums = apply_dq("premiums", premiums, {
    "member_not_null": "member_id IS NOT NULL",
    "premium_positive": "premium_amount > 0"})
merge_table(premiums, "silver", "premiums", ["premium_id"])

# COMMAND ----------
display(spark.sql(f"""SELECT table_name, rule, failed_rows, total_rows FROM {tbl('ops', 'dq_results')}
                      WHERE ingest_date = '{INGEST_DATE}' ORDER BY table_name, rule"""))
