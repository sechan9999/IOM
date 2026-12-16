# TB Screening Pipeline Monitor - Databricks (PySpark) prototype
# Bronze -> Silver -> Gold. Sample data only.

# Step 1. Bronze: load raw records from each screening site
from pyspark.sql import functions as F, Window

xray   = spark.read.table("tb.bronze_xray")      # applicant_id, site, age, xray_date, cad_score, xray_result, symptoms
sputum = spark.read.table("tb.bronze_sputum")    # applicant_id, specimen_no, collected, smear, culture, xpert, rif, result_date
tx     = spark.read.table("tb.bronze_treatment") # applicant_id, start_date, end_date, dot_doses, followup_culture
igra   = spark.read.table("tb.bronze_igra")      # applicant_id, igra_result

# Step 2. Silver: one row per applicant with lab flags
lab = (sputum.groupBy("applicant_id").agg(
        F.max(F.when(F.col("culture") == "contaminated", 1).otherwise(0)).alias("any_contam"),
        F.max(F.when(F.col("culture") == "positive", 1).otherwise(0)).alias("culture_pos"),
        F.max(F.when(F.col("xpert") == "detected", 1).otherwise(0)).alias("xpert_pos"),
        F.max(F.when(F.col("rif") == "indeterminate", 1).otherwise(0)).alias("rif_ind"),
        F.sum(F.when(F.col("culture").isin("negative", "positive"), 1).otherwise(0)).alias("valid_cultures"),
        F.max("result_date").alias("final_result_date")))

case = (xray.join(lab, "applicant_id", "left")
            .join(tx, "applicant_id", "left")
            .join(igra, "applicant_id", "left")
            .withColumn("abnormal", (F.col("cad_score") >= 60) | (F.col("xray_result") == "abnormal") | F.col("symptoms")))

# Step 3. Status rules (same rules as the dashboard)
#  contaminated or indeterminate without 3 valid cultures -> indeterminate (hold)
#  positive and treatment not complete                    -> active_tb_treatment (hold)
#  abnormal and results pending                           -> in_progress (hold)
#  positive, treatment complete, follow-up culture neg    -> cleared_after_treatment
#  otherwise                                              -> cleared
pos = (F.col("culture_pos") == 1) | (F.col("xpert_pos") == 1)
silver = case.withColumn("status",
    F.when(((F.col("any_contam") == 1) | (F.col("rif_ind") == 1)) & (F.col("valid_cultures") < 3), "indeterminate")
     .when(pos & (F.col("end_date").isNull() | (F.col("followup_culture") != "negative")), "active_tb_treatment")
     .when(F.col("abnormal") & F.col("final_result_date").isNull(), "in_progress")
     .when(pos, "cleared_after_treatment")
     .otherwise("cleared")
).withColumn("travel_hold", F.col("status").isin("indeterminate", "active_tb_treatment", "in_progress")) \
 .withColumn("days_to_result", F.datediff("final_result_date", "xray_date")) \
 .withColumn("latent_followup", (F.col("igra_result") == "positive") & (F.col("status") == "cleared"))
silver.write.mode("overwrite").saveAsTable("tb.silver_cases")

# Step 4. Gold: site metrics for the dashboard and monthly report
gold = (silver.filter("abnormal").groupBy("site").agg(
        F.count("*").alias("cultured"),
        F.avg("any_contam").alias("contam_rate"),
        F.percentile_approx("days_to_result", 0.5).alias("median_days"),
        F.sum(F.col("travel_hold").cast("int")).alias("on_hold"))
        .withColumn("contam_alert", F.col("contam_rate") > 0.05))
gold.write.mode("overwrite").saveAsTable("tb.gold_site_metrics")

# Step 5. Alerts and AI triage queue
alerts = silver.filter("status = 'indeterminate'").select("applicant_id", "site", "any_contam", "rif_ind", "xray_date")
queue  = (silver.filter("age >= 15").orderBy(F.desc("cad_score"))
               .withColumn("route", F.when((F.col("cad_score") >= 60) | F.col("symptoms"), "sputum_now").otherwise("radiologist_read")))
alerts.write.mode("overwrite").saveAsTable("tb.gold_alerts")
queue.write.mode("overwrite").saveAsTable("tb.gold_triage_queue")
