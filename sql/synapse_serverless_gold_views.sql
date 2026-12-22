-- =============================================================================
-- Serving layer - Synapse serverless SQL: one view per Gold Delta table
-- Run with ./scripts/run-synapse-sql.ps1, or in Synapse Studio -> Develop -> SQL script, connected to "Built-in".
-- Replace <storage_account> with storageAccountName from outputs.json (the script does this for you).
-- Authentication: your Entra identity (passthrough); no keys or SAS.
-- =============================================================================

-- 1. Serving database (UTF-8 collation avoids string conversion warnings on Delta/Parquet)
IF DB_ID('hip_serving') IS NULL
    CREATE DATABASE hip_serving COLLATE Latin1_General_100_BIN2_UTF8;
GO
USE hip_serving;
GO

-- 2. External data source pointing at the Gold container
IF NOT EXISTS (SELECT * FROM sys.external_data_sources WHERE name = 'gold')
    CREATE EXTERNAL DATA SOURCE gold
    WITH (LOCATION = 'https://<storage_account>.dfs.core.windows.net/gold');
GO

IF SCHEMA_ID('rpt') IS NULL EXEC('CREATE SCHEMA rpt');
GO

-- 3. Views (one per Gold table)
CREATE OR ALTER VIEW rpt.dim_member AS
SELECT * FROM OPENROWSET(BULK 'dim_member/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.dim_plan AS
SELECT * FROM OPENROWSET(BULK 'dim_plan/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.dim_provider AS
SELECT * FROM OPENROWSET(BULK 'dim_provider/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.fact_member_month AS
SELECT * FROM OPENROWSET(BULK 'fact_member_month/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.fact_claim_line AS
SELECT * FROM OPENROWSET(BULK 'fact_claim_line/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.agg_financials_monthly AS
SELECT * FROM OPENROWSET(BULK 'agg_financials_monthly/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.agg_utilization_monthly AS
SELECT * FROM OPENROWSET(BULK 'agg_utilization_monthly/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.agg_adjudication_monthly AS
SELECT * FROM OPENROWSET(BULK 'agg_adjudication_monthly/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.lag_triangle AS
SELECT * FROM OPENROWSET(BULK 'lag_triangle/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.ibnr_estimate AS
SELECT * FROM OPENROWSET(BULK 'ibnr_estimate/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.agg_mlr_annual AS
SELECT * FROM OPENROWSET(BULK 'agg_mlr_annual/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.hedis_diabetes_hba1c AS
SELECT * FROM OPENROWSET(BULK 'hedis_diabetes_hba1c/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.fwa_em_outliers AS
SELECT * FROM OPENROWSET(BULK 'fwa_em_outliers/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.fwa_duplicate_payments AS
SELECT * FROM OPENROWSET(BULK 'fwa_duplicate_payments/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.fwa_paid_without_eligibility AS
SELECT * FROM OPENROWSET(BULK 'fwa_paid_without_eligibility/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.pa_turnaround_monthly AS
SELECT * FROM OPENROWSET(BULK 'pa_turnaround_monthly/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW rpt.high_cost_claimants AS
SELECT * FROM OPENROWSET(BULK 'high_cost_claimants/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO

-- 4. Smoke tests
SELECT lob, member_months, CAST(premium AS decimal(14,0)) AS premium, CAST(paid_to_date AS decimal(14,0)) AS paid_to_date,
       CAST(ibnr AS decimal(14,0)) AS ibnr, mlr_paid_to_date, mlr_completed, mlr_minimum
FROM rpt.agg_mlr_annual
ORDER BY lob;

SELECT TOP 5 denial_carc, denial_category, SUM(lines) AS denied_lines
FROM rpt.agg_adjudication_monthly
WHERE line_status = 'DENIED'
GROUP BY denial_carc, denial_category
ORDER BY denied_lines DESC;

-- 5. Least privilege for report users (Entra group must exist)
-- CREATE USER [grp-hip-analysts] FROM EXTERNAL PROVIDER;
-- GRANT SELECT ON SCHEMA::rpt TO [grp-hip-analysts];
-- Each analyst ALSO needs Storage Blob Data Reader on the gold container (passthrough auth).
