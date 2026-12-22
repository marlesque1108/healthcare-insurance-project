# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Unity Catalog setup (run once, as a workspace admin)
# MAGIC Creates, idempotently:
# MAGIC * storage credential `hip_lake_cred` (the Databricks access connector's managed identity)
# MAGIC * external locations `hip_bronze`, `hip_silver`, `hip_gold`
# MAGIC * catalog `hip` (managed storage in `silver/_uc_managed`) with schemas `silver`, `gold`, `ops`
# MAGIC
# MAGIC Fill both widgets from `outputs.json`: `storageAccountName` and `databricksAccessConnectorId`.

# COMMAND ----------
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import AzureManagedIdentityRequest

dbutils.widgets.text("storage_account", "")
dbutils.widgets.text("access_connector_id", "")
acct = dbutils.widgets.get("storage_account")
connector = dbutils.widgets.get("access_connector_id")
assert acct and connector, "Fill both widgets from outputs.json"

w = WorkspaceClient()
existing = {c.name for c in w.storage_credentials.list()}
if "hip_lake_cred" not in existing:
    w.storage_credentials.create(
        name="hip_lake_cred",
        azure_managed_identity=AzureManagedIdentityRequest(access_connector_id=connector),
        comment="Databricks access connector for the HIP lake")
print("storage credential hip_lake_cred ready")

# COMMAND ----------
comments = {"bronze": "Raw, immutable, PHI", "silver": "Cleaned, conformed, PHI",
            "gold": "Business-ready, de-identified aggregates"}
for zone, comment in comments.items():
    spark.sql(f"""CREATE EXTERNAL LOCATION IF NOT EXISTS hip_{zone}
                  URL 'abfss://{zone}@{acct}.dfs.core.windows.net/'
                  WITH (STORAGE CREDENTIAL hip_lake_cred) COMMENT '{comment}'""")

spark.sql(f"""CREATE CATALOG IF NOT EXISTS hip
              MANAGED LOCATION 'abfss://silver@{acct}.dfs.core.windows.net/_uc_managed'
              COMMENT 'Health Insurance Platform - Contoso Health Plan (training, synthetic data)'""")
for schema, comment in {"silver": "Conformed members, eligibility, claims, payments, authorizations",
                        "gold": "De-identified claims star schema and payer KPIs",
                        "ops": "Data-quality results and run logs"}.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS hip.{schema} COMMENT '{comment}'")

display(spark.sql("SHOW SCHEMAS IN hip"))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Least privilege (optional)
# MAGIC Create the groups in the account console first, then:
# MAGIC ```sql
# MAGIC GRANT USE CATALOG ON CATALOG hip TO `hip-analysts`;
# MAGIC GRANT USE SCHEMA, SELECT ON SCHEMA hip.gold TO `hip-analysts`;
# MAGIC GRANT ALL PRIVILEGES ON SCHEMA hip.silver TO `hip-engineers`;
# MAGIC ```
