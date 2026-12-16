# TB Screening Pipeline Monitor (prototype)

A prototype for tracking pre-departure tuberculosis screening cases, from chest X-ray through sputum culture, treatment and travel clearance.

**Live dashboard:** https://sechan9999.github.io/IOM/ (live once GitHub Pages is turned on)

All data in the dashboard is sample data.

## Files

| Path | What it is |
|---|---|
| `index.html` | Self-contained static dashboard (served by GitHub Pages) |
| `pipeline/tb_pipeline.py` | Databricks PySpark pipeline that builds the tables behind the dashboard |

## Pipeline stages

- **Bronze**: raw X-ray, sputum, treatment and IGRA records from each screening site.
- **Silver**: one row per applicant with lab flags and a case status.
- **Gold**: per-site metrics (contamination rate, median days to result, cases on hold), alerts, and the AI X-ray triage queue.

## Status rule

Indeterminate or contaminated results are never counted as negative. A case with a contaminated culture or an indeterminate rifampicin result, and fewer than 3 valid cultures, is marked `indeterminate` and stays on travel hold until it is resolved.
