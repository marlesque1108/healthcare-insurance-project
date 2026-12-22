# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Read a raw X12 837P (professional claim) file
# MAGIC Clearinghouses send claims to payers as **ANSI X12 5010** files. This notebook parses the raw 837P batch in
# MAGIC `bronze/claims_x12/` into claim lines, then reconciles them with the flattened claims already in silver.
# MAGIC
# MAGIC | Segment | Meaning | Fields used |
# MAGIC | --- | --- | --- |
# MAGIC | `ISA` / `GS` / `ST` | Interchange, group and transaction envelopes | separators, sender, version `005010X222A1` |
# MAGIC | `NM1*85` | Billing provider | NPI (`XX` qualifier) |
# MAGIC | `NM1*IL` | Subscriber (the member) | member ID (`MI` qualifier) |
# MAGIC | `CLM` | Claim | claim ID, total charge, place of service |
# MAGIC | `HI` | Diagnoses | `ABK` principal, `ABF` other (ICD-10, no decimal point) |
# MAGIC | `LX` / `SV1` / `DTP*472` | Service line | line number, procedure and modifier, charge, units, service date |

# COMMAND ----------
# MAGIC %run ./_common

# COMMAND ----------
from datetime import datetime
import pandas as pd


def parse_837p(text: str):
    """Parse one 837P interchange. Separators are read from the fixed-width ISA segment."""
    elem, comp, term = text[3], text[104], text[105]
    claims, lines = [], []
    billing_npi = member_id = None
    claim = line = None
    for raw in text.split(term):
        seg = raw.strip()
        if not seg:
            continue
        e = seg.split(elem)
        tag = e[0]
        if tag == "NM1" and e[1] == "85":
            billing_npi = e[9]
        elif tag == "NM1" and e[1] == "IL":
            member_id = e[9]
        elif tag == "CLM":
            claim = dict(claim_id=e[1], member_id=member_id, billing_npi=billing_npi,
                         total_billed=float(e[2]), place_of_service=e[5].split(comp)[0], diagnoses="")
            claims.append(claim)
        elif tag == "HI":
            claim["diagnoses"] = ",".join(x.split(comp)[1] for x in e[1:])
        elif tag == "LX":
            line = dict(claim_id=claim["claim_id"], line_number=int(e[1]))
            lines.append(line)
        elif tag == "SV1":
            proc = e[1].split(comp)
            line.update(procedure_code=proc[1], modifier=proc[2] if len(proc) > 2 else None,
                        billed_amount=float(e[2]), units=int(float(e[4])))
        elif tag == "DTP" and e[1] == "472":
            line["service_date"] = datetime.strptime(e[3], "%Y%m%d").date()
    return claims, lines


files = spark.read.text(f"{lake('bronze')}/claims_x12/ingest_date={INGEST_DATE}/", wholetext=True).collect()
all_claims, all_lines = [], []
for f in files:
    c, l = parse_837p(f.value)
    all_claims += c
    all_lines += l
print(f"{len(files)} file(s), {len(all_claims)} claims, {len(all_lines)} service lines")

x12_claims = spark.createDataFrame(pd.DataFrame(all_claims))
x12_lines = spark.createDataFrame(pd.DataFrame(all_lines))
write_table(x12_claims, "silver", "x12_837p_claims")
write_table(x12_lines, "silver", "x12_837p_lines")
display(spark.table(tbl("silver", "x12_837p_claims")))

# COMMAND ----------
# MAGIC %md ## Reconcile the raw EDI with the flattened claims in silver

# COMMAND ----------
silver = spark.table(tbl("silver", "claim_lines")).select(
    "claim_id", "line_number", F.col("procedure_code").alias("silver_procedure_code"),
    F.col("billed_amount").alias("silver_billed_amount"), F.col("service_date").alias("silver_service_date"))
recon = (spark.table(tbl("silver", "x12_837p_lines")).join(silver, ["claim_id", "line_number"], "left")
    .withColumn("matches", (F.col("procedure_code") == F.col("silver_procedure_code"))
                & (F.abs(F.col("billed_amount") - F.col("silver_billed_amount")) < 0.01)
                & (F.col("service_date") == F.col("silver_service_date"))))
display(recon.groupBy("matches").count())
