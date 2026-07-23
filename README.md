# Google Sheet Pipeline

Cleans and merges Cloud Run execution logs from Google Sheets, then loads
the unified dataset into BigQuery. Includes failure detection with
automatic email alerts.

## What it does
- Pulls raw log data from two Google Sheet tabs
- Validates columns against a data-dictionary "blueprint" tab
- Cleans headers, drops malformed rows, casts numeric columns
- Merges the two cleaned tables on shared keys
- Loads the result into BigQuery (append-only, dedup'd by execution_name)
- Emails an alert if any Cloud Run executions are marked "failed"

## Setup
1. `pip install -r requirements.txt`
2. Set environment variables (see `.env.example`)
3. Place your GCP service account key at the path in `GOOGLE_APPLICATION_CREDENTIALS`
4. Run: `python main.py` (Flask/Cloud Run) or `python clean.py` (standalone script)

## Stack
Python, pandas, gspread, Google BigQuery, Flask, Docker
