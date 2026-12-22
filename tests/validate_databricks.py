# Databricks notebook source
# MAGIC %md
# MAGIC # validate - answer-key numbers from the cloud run (returned as JSON with dbutils.notebook.exit)

# COMMAND ----------
import json

dbutils.widgets.text("catalog", "hip")
c = dbutils.widgets.get("catalog")


def one(sql):
    r = spark.sql(sql).collect()
    return [row.asDict() for row in r]


def num(v):
    return float(v) if v is not None else None


out = {}
for t in ["members", "enrollment_spans", "member_months", "claims", "claim_lines", "claim_payments", "prior_auths", "premiums", "providers"]:
    out[f"silver.{t}"] = spark.table(f"{c}.silver.{t}").count()
out["dq_rules"] = one(f"SELECT COUNT(DISTINCT table_name || rule) n FROM {c}.ops.dq_results")[0]["n"]
out["dq_failures"] = {f"{r['table_name']}.{r['rule']}": r["f"] for r in one(
    f"SELECT table_name, rule, MAX(failed_rows) f FROM {c}.ops.dq_results GROUP BY 1, 2 HAVING MAX(failed_rows) > 0")}
out["voided_claims"] = one(f"SELECT COUNT(*) n FROM {c}.silver.claims WHERE is_void")[0]["n"]
out["fact_claim_line"] = spark.table(f"{c}.gold.fact_claim_line").count()
out["line_status"] = {r["line_status"]: r["n"] for r in one(f"SELECT line_status, COUNT(*) n FROM {c}.gold.fact_claim_line GROUP BY 1")}
out["financials"] = {r["lob"]: {"mm": r["mm"], "pmpm_paid": num(r["pmpm_paid"]), "premium_pmpm": num(r["premium_pmpm"]), "mlr_ptd": num(r["mlr"])} for r in one(f"""
    SELECT lob, SUM(member_months) mm, ROUND(SUM(paid)/SUM(member_months),2) pmpm_paid,
           ROUND(SUM(premium)/SUM(member_months),2) premium_pmpm, ROUND(SUM(paid)/SUM(premium),4) mlr
    FROM {c}.gold.agg_financials_monthly GROUP BY lob""")}
out["mlr_annual"] = {r["lob"]: {"paid_to_date": round(num(r["paid_to_date"])), "ibnr": round(num(r["ibnr"])),
                                "mlr_ptd": num(r["mlr_paid_to_date"]), "mlr_completed": num(r["mlr_completed"])}
                     for r in one(f"SELECT * FROM {c}.gold.agg_mlr_annual")}
out["ibnr_total"] = round(sum(v["ibnr"] for v in out["mlr_annual"].values()))
out["completion_dec"] = {r["lob"]: num(r["completion_pct"]) for r in one(
    f"SELECT lob, completion_pct FROM {c}.gold.ibnr_estimate WHERE incurred_month = '2025-12-01'")}
out["utilization"] = {r["lob"]: {"admits_per_1000": num(r["a"]), "er_per_1000": num(r["e"])} for r in one(f"""
    SELECT lob, ROUND(SUM(ip_admits)/SUM(member_months)*12000,1) a, ROUND(SUM(er_visits)/SUM(member_months)*12000,1) e
    FROM {c}.gold.agg_utilization_monthly GROUP BY lob""")}
d = one(f"""SELECT SUM(CASE WHEN line_status='DENIED' THEN lines ELSE 0 END) denied, SUM(lines) total
            FROM {c}.gold.agg_adjudication_monthly""")[0]
out["denied_lines"], out["adjudicated_lines"] = d["denied"], d["total"]
out["denials_by_carc"] = {r["denial_carc"]: r["n"] for r in one(
    f"SELECT denial_carc, SUM(lines) n FROM {c}.gold.agg_adjudication_monthly WHERE line_status='DENIED' GROUP BY 1")}
out["hedis"] = {r["lob"]: [r["denominator"], r["numerator"], num(r["rate"])] for r in one(f"SELECT * FROM {c}.gold.hedis_diabetes_hba1c")}
out["fwa_flagged"] = sorted(r["rendering_npi"] for r in one(f"SELECT rendering_npi FROM {c}.gold.fwa_em_outliers WHERE flagged"))
dp = one(f"SELECT COUNT(*) g, ROUND(SUM(overpayment),2) o FROM {c}.gold.fwa_duplicate_payments")[0]
out["dup_groups"], out["dup_overpayment"] = dp["g"], num(dp["o"])
ne = one(f"SELECT COUNT(*) n, ROUND(SUM(paid_amount),2) p FROM {c}.gold.fwa_paid_without_eligibility")[0]
out["no_elig_lines"], out["no_elig_paid"] = ne["n"], num(ne["p"])
out["pa_on_time"] = {r["request_type"]: num(r["r"]) for r in one(
    f"SELECT request_type, ROUND(SUM(on_time)/SUM(requests),4) r FROM {c}.gold.pa_turnaround_monthly GROUP BY 1")}
out["high_cost_claimants"] = one(f"SELECT COUNT(*) n FROM {c}.gold.high_cost_claimants")[0]["n"]
try:
    x = spark.table(f"{c}.silver.x12_837p_lines")
    s = spark.table(f"{c}.silver.claim_lines").selectExpr("claim_id", "line_number", "procedure_code AS sp", "billed_amount AS sb")
    out["x12_lines"] = x.count()
    out["x12_matches"] = x.join(s, ["claim_id", "line_number"]).filter("procedure_code = sp AND abs(billed_amount - sb) < 0.01").count()
except Exception as e:
    out["x12_error"] = str(e)[:300]
dbutils.notebook.exit(json.dumps(out, default=str))
