# TB Screening Pipeline Monitor (prototype)

**Live dashboard:** https://sechan9999.github.io/IOM/

A prototype for tracking pre-departure tuberculosis screening cases, from chest X-ray through sputum culture, treatment and travel clearance.

All data is made up. The Databricks pipeline in `pipeline/` is a design example that implements the same rules as the dashboard; it is not connected to the page.

## Files

| Path | What it is |
|---|---|
| `index.html` | Self-contained static dashboard (served by GitHub Pages) |
| `pipeline/tb_pipeline.py` | Databricks PySpark design example (Bronze, Silver, Gold) using the same status rules |

## Pipeline stages

- **Bronze**: raw X-ray, sputum, treatment and IGRA records from each screening site.
- **Silver**: one row per applicant with lab flags and case status flags.
- **Gold**: per-site metrics, alerts, the AI X-ray triage queue and the latent TB cascade.

## Status rules (v3.0)

- A positive culture or molecular result comes first: the case is active TB even if another specimen was contaminated.
- Indeterminate or contaminated results are never counted as negative. Without enough valid cultures the case stays unresolved and on travel hold.
- Status is held in several flags rather than one value: `confirmed_positive`, `unresolved_result`, `treatment_status`, `travel_hold`.
- "Meets clearance criteria" means the rules are met; clinician confirmation is still required, following the destination country's guidance.

## Data dictionary (CSV upload)

Required columns: `id`, `site`, `age`, `symptoms`, `cxr_date`, `cad`, `referred`.

| Column | Meaning |
|---|---|
| `id` | Applicant ID |
| `site` | Screening site |
| `age` | Age in years |
| `sex` | Sex |
| `symptoms` | TB symptoms present (yes/no) |
| `cxr_date` | Chest X-ray date |
| `cxr_read` | X-ray has been read (yes/no) |
| `cad` | AI (CAD) score, 0 to 100 |
| `referred` | Referred for sputum testing (yes/no) |
| `specimens_tested` | Number of sputum specimens tested |
| `specimens_contaminated` | Number of contaminated specimens |
| `valid_cultures` | Number of valid culture results |
| `culture_positive` | Any culture positive (yes/no) |
| `molecular_positive` | Molecular test detected TB (yes/no) |
| `molecular_indeterminate` | Molecular result indeterminate (yes/no) |
| `result_pending` | Results still pending (yes/no) |
| `result_date` | Final result date |
| `alert_date` | Date the alert was opened |
| `alert_owner` | Person responsible for the alert |
| `repeat_resolved` | Repeat test resolved the issue (yes/no) |
| `dst_result` | Drug susceptibility test result |
| `treatment_start` | Treatment start date |
| `treatment_end` | Treatment end date |
| `followup_culture_negative` | Follow-up culture negative (yes/no) |
| `igra_tested` | IGRA test done (yes/no) |
| `igra_positive` | IGRA positive (yes/no) |
| `tpt_start` | TB preventive treatment start date |
| `tpt_complete` | TB preventive treatment completed (yes/no) |
| `final_dx` | Final diagnosis |

The CSV stays in the browser; nothing is uploaded to a server.

## v3 changes

- Status rules v3.0: positive result first, with multiple flags (`confirmed_positive`, `unresolved_result`, `treatment_status`, `travel_hold`).
- "Meets clearance criteria" wording, with clinician confirmation required.
- Contamination counted per specimen, with separate targets: solid media 5%, liquid media 10%.
- Turnaround shows median with IQR, percent within 60 days, and the count still pending.
- Alerts show alert date, real days open, owner, a 14-day due date and an overdue flag.
- AI queue limited to unread X-rays for ages 15 and over, with the in-use threshold (60) shown, plus a what-if threshold panel with Wilson CIs, PPV, sputum tests per 1,000 and a subgroup table.
- Latent TB cascade: IGRA tested, positive, TPT started, TPT completed.
- Monthly report by X-ray month, with an as-of date and the rules version.
- Case timeline shows only recorded events; otherwise "No record".
- CSV template download, a parser that handles quoted values, and row validation.
- v3.1: months with fewer than 30 specimens with results are shown grey, marked "few" and not judged, in the trend chart, its table and the report.

## v2 changes

- Rates show their denominators and Wilson 95% confidence intervals.
- Six-month p-chart of contamination rate with control limits.
- AI triage threshold slider that shows sensitivity and specificity at the chosen cutoff.
- Click a case row to see its timeline.
- Upload a CSV to replace the sample data in the browser.
