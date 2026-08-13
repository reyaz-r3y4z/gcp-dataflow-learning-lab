# Google Cloud Dataflow Learning Lab

> An interactive, portfolio-ready journey from Apache Beam fundamentals to production Dataflow operations on Google Cloud.

[Open the learning site](https://reyaz-r3y4z.github.io/gcp-dataflow-learning-lab/) · [Start the workbook](./WORKBOOK.md) · [View the first pipeline](./pipelines/sales_batch.py)

![Learning path](https://img.shields.io/badge/path-zero%20to%20expert-58a6ff) ![Python](https://img.shields.io/badge/Python-Apache%20Beam-ffd43b) ![GCP](https://img.shields.io/badge/GCP-Dataflow-4285f4)

This repository is a hands-on course for learning **Apache Beam** and **Google Cloud Dataflow** with Python.

## Portfolio highlights

- Interactive browser-based course map hosted on GitHub Pages
- Tested Apache Beam batch pipeline and realistic sample data
- Guided GCP batch and Pub/Sub streaming labs
- Event-time, windows, triggers, watermarks, late-data, and delivery semantics
- Production operations: metrics, IAM, troubleshooting, cost, Flex Templates, and CI/CD
- Capstone architecture with measurable acceptance criteria

## What you will build

1. A local batch pipeline that cleans and summarizes sales data.
2. A Cloud Storage-to-BigQuery batch pipeline on Dataflow.
3. A Pub/Sub-to-BigQuery streaming pipeline with event-time windows.
4. A resilient pipeline with validation, metrics, tests, and a dead-letter path.
5. A deployable Flex Template and a production operations runbook.

## Course map

| Level | Modules | Outcome |
|---|---:|---|
| Foundation | 0-2 | Explain Dataflow, Beam, runners, transforms, and `PCollection` |
| Practitioner | 3-5 | Build and test batch pipelines locally and on GCP |
| Advanced | 6-8 | Build correct streaming pipelines using event time and windows |
| Production | 9-12 | Operate, secure, deploy, troubleshoot, and optimize jobs |
| Expert | 13 + capstone | Make architecture and reliability trade-offs independently |

The complete learning sequence is in [WORKBOOK.md](./WORKBOOK.md). Begin at Module 0 and record answers in [LEARNING_JOURNAL.md](./LEARNING_JOURNAL.md).

## Publish the learning site

1. Create a public GitHub repository named `gcp-dataflow-learning-lab`.
2. If you fork this project, replace `reyaz-r3y4z` in this README and in `docs/index.html` with your username.
3. Push this project to the repository's `main` branch.
4. In GitHub, open **Settings → Pages** and select **GitHub Actions** as the source.
5. The included workflow publishes the site automatically.

To feature it on your GitHub profile, copy [PROFILE_SNIPPET.md](./PROFILE_SNIPPET.md) into your profile README and replace the placeholders.

## Local setup

PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
pytest
python pipelines\sales_batch.py --input data\sales.csv --output output\summary
Get-Content output\summary*
```

The first run uses Beam's local `DirectRunner`; it does not create Google Cloud resources.

## Study rhythm

Use 60-90 minutes per session: 15 minutes concepts, 35 minutes lab, 15 minutes investigation, and 10 minutes journal/quiz. Do not move on until you can answer the checkpoint without notes.
