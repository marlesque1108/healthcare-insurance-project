-- KPI check: the headline numbers straight from the Gold views (run against hip_serving).
-- Expected with the course data pack (seed 2025, data as of 2026-01-31):
--   member_months 77685 | claim_lines 97551 | denial_rate_pct 5.75 | ibnr 650859
--   Commercial 0.7846 / 0.8153 | Medicaid 0.8600 / 0.9081 | Medicare Advantage 0.8484 / 0.8832  (MLR paid to date / completed)
SELECT (SELECT SUM(member_months) FROM rpt.agg_financials_monthly) AS member_months,
       (SELECT COUNT(*) FROM rpt.fact_claim_line) AS claim_lines,
       (SELECT CAST(100.0 * SUM(CASE WHEN line_status = 'DENIED' THEN lines ELSE 0 END) / SUM(lines) AS decimal(5,2))
          FROM rpt.agg_adjudication_monthly) AS denial_rate_pct,
       (SELECT CAST(SUM(ibnr) AS decimal(14,0)) FROM rpt.agg_mlr_annual) AS ibnr;
GO
SELECT lob, mlr_paid_to_date, mlr_completed, mlr_minimum
FROM rpt.agg_mlr_annual
ORDER BY lob;
