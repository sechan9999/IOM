# TB Screening Pipeline Monitor - Databricks (PySpark) design example, rules v3.0
# Bronze -> Silver -> Gold. Implements the same status rules as the dashboard.
# Not connected to the dashboard. Sample schema only; no real data.

from pyspark.sql import functions as F

# Step 1. Bronze: raw tables, one row per event or specimen
xray    = spark.read.table("tb.bronze_xray")       # applicant_id, site, age, sex, symptoms, cxr_date, cxr_read, cad_score, referred
spec    = spark.read.table("tb.bronze_specimen")   # applicant_id, specimen_id, collected_date, media, culture (negative/positive/contaminated/pending), result_date
mol     = spark.read.table("tb.bronze_molecular")  # applicant_id, test_date, result (detected/not_detected/indeterminate), rif
repeat  = spark.read.table("tb.bronze_repeat")     # applicant_id, resolved_date
alert   = spark.read.table("tb.bronze_alert")      # applicant_id, alert_date, owner
tx      = spark.read.table("tb.bronze_treatment")  # applicant_id, start_date, end_date, followup_culture
igra    = spark.read.table("tb.bronze_igra")       # applicant_id, igra_result, tpt_start, tpt_complete

# Step 2. Schema checks and de-duplication before anything else
xray = xray.dropDuplicates(["applicant_id"])
bad = xray.filter(F.col("cad_score").isNull() | ~F.col("cad_score").between(0, 100) | F.col("cxr_date").isNull())
bad.write.mode("overwrite").saveAsTable("tb.quarantine_xray")      # reviewed by data team, not dropped silently
xray = xray.subtract(bad)
spec = spec.dropDuplicates(["applicant_id", "specimen_id"])

# Step 3. Silver: per-applicant lab flags (specimen counts kept for QA)
lab = spec.groupBy("applicant_id").agg(
    F.count("*").alias("specimens_tested"),
    F.sum((F.col("culture") == "contaminated").cast("int")).alias("specimens_contaminated"),
    F.sum(F.col("culture").isin("negative", "positive").cast("int")).alias("valid_cultures"),
    F.max((F.col("culture") == "positive").cast("int")).alias("culture_pos"),
    F.max((F.col("culture") == "pending").cast("int")).alias("result_pending"),
    F.max("result_date").alias("result_date"))
m = mol.groupBy("applicant_id").agg(
    F.max((F.col("result") == "detected").cast("int")).alias("mol_pos"),
    F.max((F.col("result") == "indeterminate").cast("int")).alias("mol_ind"))

case = (xray.join(lab, "applicant_id", "left").join(m, "applicant_id", "left")
            .join(repeat, "applicant_id", "left").join(alert, "applicant_id", "left")
            .join(tx, "applicant_id", "left").join(igra, "applicant_id", "left")
            .fillna(0, ["specimens_tested", "specimens_contaminated", "culture_pos", "result_pending", "mol_pos", "mol_ind"]))

# Step 4. Flags, then status in priority order (positive result first)
confirmed  = (F.col("culture_pos") == 1) | (F.col("mol_pos") == 1)
pending    = F.col("referred") & (F.col("result_pending") == 1)
unresolved = (~confirmed & F.col("referred") & ~pending &
              (((F.col("mol_ind") == 1) & F.col("resolved_date").isNull())
               | F.col("valid_cultures").isNull() | (F.col("valid_cultures") < 3)))
post_tx_ok = F.col("end_date").isNotNull() & (F.col("followup_culture") == "negative")

silver = (case
    .withColumn("confirmed_positive", confirmed)
    .withColumn("unresolved_result", unresolved)
    .withColumn("treatment_status", F.when(F.col("end_date").isNotNull(), "complete")
                                     .when(F.col("start_date").isNotNull(), "ongoing").otherwise("none"))
    .withColumn("status",
        F.when(confirmed & post_tx_ok, "meets_post_treatment_criteria")
         .when(confirmed, "active_tb_hold")
         .when(unresolved, "unresolved_hold")
         .when(pending | (~F.col("referred") & ~F.col("cxr_read")), "pending_hold")
         .otherwise("meets_clearance_criteria"))        # clinician confirmation still required
    .withColumn("travel_hold", F.col("status").endswith("_hold"))
    .withColumn("days_to_result", F.datediff("result_date", "cxr_date"))
    .withColumn("rules_version", F.lit("3.0")))
silver.write.mode("overwrite").saveAsTable("tb.silver_cases")

# Step 5. Gold: specimen-level contamination by site, media and month
contam = (spec.join(xray.select("applicant_id", "site"), "applicant_id")
              .filter(F.col("culture") != "pending")
              .withColumn("month", F.date_format("collected_date", "yyyy-MM"))
              .groupBy("site", "media", "month").agg(
                  F.count("*").alias("specimens"),
                  F.sum((F.col("culture") == "contaminated").cast("int")).alias("contaminated"))
              .withColumn("rate", F.col("contaminated") / F.col("specimens"))
              .withColumn("target", F.when(F.col("media") == "liquid", 0.10).otherwise(0.05)))
contam.write.mode("overwrite").saveAsTable("tb.gold_contamination")

tat = (silver.filter("referred").groupBy("site").agg(
        F.percentile_approx("days_to_result", [0.25, 0.5, 0.75]).alias("tat_q"),
        F.avg((F.col("days_to_result") <= 60).cast("int")).alias("within_60d"),
        F.sum(F.col("result_pending")).alias("pending")))
tat.write.mode("overwrite").saveAsTable("tb.gold_turnaround")

# Step 6. Alerts with owner and due date, and the unread X-ray queue
alerts = (silver.filter("unresolved_result")
    .withColumn("days_open", F.datediff(F.current_date(), "alert_date"))
    .withColumn("due_date", F.date_add("alert_date", 14))
    .withColumn("overdue", F.current_date() > F.col("due_date"))
    .select("applicant_id", "site", "alert_date", "owner", "days_open", "due_date", "overdue"))
alerts.write.mode("overwrite").saveAsTable("tb.gold_alerts")

queue = (silver.filter((F.col("age") >= 15) & ~F.col("cxr_read"))
    .orderBy(F.desc("cad_score"))
    .select("applicant_id", "site", "cxr_date", "cad_score", "symptoms", "referred"))
queue.write.mode("overwrite").saveAsTable("tb.gold_unread_queue")

# Step 7. Latent TB cascade (active TB excluded)
ltbi = (silver.filter(~F.col("confirmed_positive")).agg(
    F.sum(F.col("igra_result").isNotNull().cast("int")).alias("igra_tested"),
    F.sum((F.col("igra_result") == "positive").cast("int")).alias("igra_positive"),
    F.sum(F.col("tpt_start").isNotNull().cast("int")).alias("tpt_started"),
    F.sum(F.col("tpt_complete").isNotNull().cast("int")).alias("tpt_completed")))
ltbi.write.mode("overwrite").saveAsTable("tb.gold_ltbi_cascade")
