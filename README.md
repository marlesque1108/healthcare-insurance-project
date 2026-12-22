<<<<<<< HEAD
# Health Insurance Platform (HIP) — Contoso Health Plan

An end-to-end claims and member analytics platform for a fictional health plan, built on Azure. It is the course project for **Build a Health Insurance Analytics Platform on Azure**.

All data is synthetic. No real members, providers or claims.

## What it does

| Layer | Service | What happens |
| --- | --- | --- |
| Land | ADLS Gen2 `landing` | Payer files arrive: 834 enrollment, 837 claims, 835 remittance, 278 prior auth, premiums, reference data, raw X12 |
| Ingest | Azure Data Factory | `pl_ingest_landing_to_bronze` copies every source to `bronze/<source>/ingest_date=<date>/` |
| Transform | Azure Databricks + Unity Catalog | `01` cleans to `hip.silver`; `02` builds payer KPIs in `hip.gold`; `03` parses raw X12 837P |
| Serve | Synapse serverless SQL | `hip_serving.rpt.*` views over gold, no data copy |
| Report | Power BI | Executive, medical economics, claims operations, quality and program integrity |
| Run | Entra ID, Key Vault, Log Analytics, Monitor, GitHub Actions | Identities not keys, logs, failure alerts, budget, CI/CD |

## Folders

| Folder | Contents |
| --- | --- |
| `infra/` | `main.bicep`: the whole platform in one template |
| `scripts/` | deploy, upload, run ingestion, run Synapse SQL, CI/CD identity, teardown, generate data |
| `datagen/` | `generate_payer_data.py`: the synthetic payer data generator (Python, no packages) |
| `databricks/` | `_common`, `00`–`03` notebooks, `cluster-demo.json` |
| `sql/` | Synapse views and the KPI check query |
| `powerbi/` | `make-pbids.ps1`, `measures.dax` |
| `monitoring/` | KQL queries and `run-queries.ps1` |
| `tests/` | `run_local.py`: runs the notebooks on local PySpark 3.5 to test logic without Azure |
| `.github/workflows/` | `infra.yml`: lint, what-if, deploy dev then test |

## Quick start

```powershell
cd C:\hip\health-insurance-platform
Get-ChildItem -Recurse | Unblock-File
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
az login
./scripts/deploy.ps1 -Suffix <initials> -OwnerEmail <you@org.com> -Location eastus2
./scripts/upload-to-landing.ps1
./scripts/run-ingestion.ps1
# Databricks: import databricks/*.py into /Shared/hip, run 00, then 01, 02, 03
./scripts/run-synapse-sql.ps1
./scripts/run-synapse-sql.ps1 -SqlFile sql/kpi_check.sql -Database hip_serving
./powerbi/make-pbids.ps1
./scripts/teardown.ps1
```

The course walks through every step and gives the expected result of each.
=======
# healthcare-insurance-project
>>>>>>> cfdba755554fde09c3bdb2d162fa63bb28f3ca03
