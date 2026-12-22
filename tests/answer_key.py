# Answer key: run after notebooks 01-03 in the local harness (tests/run_local.py ... tests/answer_key.py)
# Prints every number the course asks learners to check.

# COMMAND ----------
def q(sql, n=40):
    spark.sql(sql).show(n, truncate=False)


S = lambda n: tbl("silver", n)
Gt = lambda n: tbl("gold", n)
print("\n######## ANSWER KEY ########")
for name in ["members", "enrollment_spans", "member_months", "claims", "claim_lines", "claim_payments", "prior_auths",
             "premiums", "providers"]:
    print(f"silver.{name}: {spark.table(S(name)).count()}")
q(f"SELECT table_name, rule, failed_rows FROM {tbl('ops', 'dq_results')} WHERE failed_rows > 0")
q(f"SELECT COUNT(DISTINCT rule || table_name) AS rules_evaluated FROM {tbl('ops', 'dq_results')}")
q(f"SELECT COUNT(*) AS voided_claims FROM {S('claims')} WHERE is_void")
q(f"SELECT line_status, COUNT(*) lines, ROUND(SUM(paid_amount),0) paid FROM {Gt('fact_claim_line')} GROUP BY 1 ORDER BY 1")
q(f"""SELECT lob, SUM(member_months) mm, ROUND(SUM(premium),0) premium, ROUND(SUM(allowed),0) allowed, ROUND(SUM(paid),0) paid,
             ROUND(SUM(allowed)/SUM(member_months),2) pmpm_allowed, ROUND(SUM(paid)/SUM(member_months),2) pmpm_paid,
             ROUND(SUM(premium)/SUM(member_months),2) premium_pmpm, ROUND(SUM(paid)/SUM(premium),4) mlr_ptd
      FROM {Gt('agg_financials_monthly')} GROUP BY lob ORDER BY lob""")
q(f"""SELECT plan_id, SUM(member_months) mm, ROUND(SUM(paid)/SUM(premium),4) mlr_ptd,
             ROUND(SUM(member_cost_share)/SUM(allowed),4) member_share
      FROM {Gt('agg_financials_monthly')} GROUP BY plan_id ORDER BY plan_id""")
q(f"""SELECT lob, SUM(ip_admits) admits, SUM(er_visits) er, SUM(member_months) mm,
             ROUND(SUM(ip_admits)/SUM(member_months)*12000,1) admits_per_1000, ROUND(SUM(er_visits)/SUM(member_months)*12000,1) er_per_1000,
             ROUND(SUM(office_visits)/SUM(member_months)*12000,1) office_per_1000
      FROM {Gt('agg_utilization_monthly')} GROUP BY lob ORDER BY lob""")
q(f"""SELECT ROUND(SUM(CASE WHEN line_status='DENIED' THEN lines END)/SUM(lines),4) denial_rate,
             SUM(CASE WHEN line_status='DENIED' THEN lines END) denied, SUM(lines) adjudicated FROM {Gt('agg_adjudication_monthly')}""")
q(f"""SELECT denial_carc, denial_category, SUM(lines) lines FROM {Gt('agg_adjudication_monthly')} WHERE line_status='DENIED'
      GROUP BY 1,2 ORDER BY 3 DESC""")
q(f"SELECT * FROM {Gt('agg_mlr_annual')} ORDER BY lob")
q(f"SELECT lob, incurred_month, development_months, paid_to_date, development_factor, completion_pct, ibnr FROM {Gt('ibnr_estimate')} WHERE incurred_month >= '2025-09-01' ORDER BY lob, incurred_month")
q(f"SELECT * FROM {Gt('hedis_diabetes_hba1c')} ORDER BY lob")
q(f"SELECT rendering_npi, provider_name, specialty, em_lines, pct_99215, peer_avg_pct_99215, z_score FROM {Gt('fwa_em_outliers')} WHERE flagged ORDER BY z_score DESC")
q(f"SELECT COUNT(*) dup_groups, SUM(claim_count) claims, ROUND(SUM(overpayment),2) overpayment FROM {Gt('fwa_duplicate_payments')}")
q(f"SELECT COUNT(*) lines, ROUND(SUM(paid_amount),2) paid FROM {Gt('fwa_paid_without_eligibility')}")
q(f"""SELECT request_type, SUM(requests) requests, SUM(approved) approved, SUM(denied) denied,
             ROUND(SUM(approved)/SUM(requests),4) approval_rate, ROUND(SUM(on_time)/SUM(requests),4) on_time_rate
      FROM {Gt('pa_turnaround_monthly')} GROUP BY 1 ORDER BY 1""")
q(f"SELECT lob, COUNT(*) members, ROUND(SUM(allowed),0) allowed, ROUND(MAX(allowed),0) max_allowed FROM {Gt('high_cost_claimants')} GROUP BY lob ORDER BY lob")
q(f"SELECT service_category, ROUND(SUM(allowed_amount),0) allowed FROM {Gt('fact_claim_line')} WHERE line_status='PAID' GROUP BY 1 ORDER BY 2 DESC")
q(f"SELECT COUNT(*) pended_lines, COUNT(DISTINCT claim_id) pended_claims FROM {Gt('fact_claim_line')} WHERE line_status='PENDED'")
q(f"SELECT COUNT(*) x12_lines FROM {S('x12_837p_lines')}")
