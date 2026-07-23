"""
han_log_pipeline_with_alerts.py

This is your original pipeline (gspread + BigQuery), with two things
layered on top, unchanged from your logic otherwise:

  1. A check for Cloud Run executions marked as failed in the sheet's
     own status column — emails you a list if any are found.
  2. A try/except around the whole run, so if the SCRIPT ITSELF crashes
     (auth failure, network issue, BigQuery rejects the load, etc.),
     you get an email with the exact step and traceback instead of it
     failing silently.

Setup (in addition to what your script already needs):
  pip install gspread oauth2client

Email (Gmail SMTP shown; swap SMTP_HOST/PORT for another provider):
  1. Enable 2-Step Verification on the sending account
  2. Create an App Password: https://myaccount.google.com/apppasswords
  3. Set the env vars below (SMTP_USER, SMTP_PASSWORD, ALERT_TO_EMAIL)

Run manually:
  python han_log_pipeline_with_alerts.py

Run on a schedule:
  cron, Windows Task Scheduler, or as a Cloud Function / Cloud Run job
  triggered by Cloud Scheduler.
"""

import os
import sys
import smtplib
import traceback
from email.mime.text import MIMEText

import pandas as pd
import numpy as np
import gspread
from oauth2client.service_account import ServiceAccountCredentials
from google.oauth2 import service_account
from google.cloud import bigquery
import re

# === CONFIGURATION (unchanged from your script) ===
SPREADSHEET_ID = os.environ.get("SPREADSHEET_ID")
GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
BQ_DATASET_ID = os.environ.get("BQ_DATASET_ID", "audit_logs")
BQ_TABLE_ID = os.environ.get("BQ_TABLE_ID", "unified_event_logs")
KEY_FILE = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "credentials.json")

# === ALERTING CONFIG (new) ===
# The column that records whether a Cloud Run execution succeeded or
# failed. Adjust if your blueprint tabs name it differently
# (e.g. "run_status" instead of "status").
STATUS_COLUMN_CANDIDATES = ["status", "run_status", "execution_status"]
FAILURE_VALUES = {"fail", "failed"}

SMTP_HOST = os.environ.get("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "587"))
SMTP_USER = os.environ.get("SMTP_USER")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD")
ALERT_TO_EMAIL = os.environ.get("Email Alert", SMTP_USER)

# === SHEET TAB NAMES (name-based, not positional) ===
# The two data-dictionary/blueprint tabs, and the two actual log tabs.
# Fill in the real tab names as they appear at the bottom of the sheet
# in Google Sheets — these are placeholders.
DICT_TAB_1 = os.environ.get("DICT_TAB_1", "cloud_run_runs schema")
DICT_TAB_2 = os.environ.get("DICT_TAB_2", "cloud_run_brand_events_schema")
LOG_TAB_1 = os.environ.get("LOG_TAB_1", "cloud_run_runs_1")
LOG_TAB_2 = os.environ.get("LOG_TAB_2", "cloud_run_brand_events_1")


def send_email_alert(subject: str, body: str):
    if not SMTP_USER or not SMTP_PASSWORD:
        print("SMTP_USER / SMTP_PASSWORD not set — cannot send email.", file=sys.stderr)
        return
    msg = MIMEText(body)
    msg["Subject"] = subject
    msg["From"] = SMTP_USER
    msg["To"] = ALERT_TO_EMAIL
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
        server.starttls()
        server.login(SMTP_USER, SMTP_PASSWORD)
        server.sendmail(SMTP_USER, [ALERT_TO_EMAIL], msg.as_string())
 
 
def check_for_failed_runs(df: pd.DataFrame, label: str):
    """Look for a status-like column and alert on any failed rows found.
    Safe no-op if the column isn't present in this particular sheet."""
    status_col = next((c for c in STATUS_COLUMN_CANDIDATES if c in df.columns), None)
    if status_col is None:
        return  # this sheet doesn't carry a status column — nothing to check
 
    mask = df[status_col].astype(str).str.strip().str.lower().isin(FAILURE_VALUES)
    failed = df.loc[mask]
    if failed.empty:
        print(f"[alert] {label}: no failed executions found ({len(df)} rows checked).")
        return
 
    body = format_failure_email(failed, label)
    send_email_alert(f"[ALERT] {len(failed)} Cloud Run execution(s) failed ({label})", body)
    print(f"[alert] {label}: sent alert for {len(failed)} failed execution(s).")
 
 
def format_failure_email(failed: pd.DataFrame, label: str, max_rows: int = 15) -> str:
    """Build a short, readable summary instead of dumping the whole table."""
    lines = [f"{len(failed)} Cloud Run execution(s) failed in {label}.\n"]
 
    for _, row in failed.head(max_rows).iterrows():
        job = row.get("job_name", "unknown job")
        execution = row.get("execution_name", "unknown execution")
        line = f"• {job} — {execution}"
 
        # Add a short error snippet if one's available, without dumping
        # the full raw log text.
        for err_col in ("error_message", "first_error_message", "message"):
            if err_col in failed.columns and pd.notna(row.get(err_col)):
                snippet = str(row[err_col])[:120]
                line += f"\n   ↳ {snippet}"
                break
 
        lines.append(line)
 
    remaining = len(failed) - max_rows
    if remaining > 0:
        lines.append(f"\n…and {remaining} more not shown.")
 
    return "\n".join(lines)
 
 
def extract_blueprint_columns(sheet):
    matrix = sheet.get_all_values()
    df_meta = pd.DataFrame(matrix[1:], columns=matrix[0])
    df_meta.columns = df_meta.columns.str.strip()
    if '欄位' in df_meta.columns:
        fields = df_meta['欄位'].astype(str).str.strip()
        return [f for f in fields if f and not re.match(r'^\d+\.', f)]
    return []
 
 
def clean_log_sheet(sheet, blueprint_vars):
    raw_data = sheet.get_all_values()
    if len(raw_data) <= 1:
        return pd.DataFrame()
 
    df = pd.DataFrame(raw_data[1:], columns=raw_data[0])
    df.columns = df.columns.str.strip()
    df = df.dropna(how='all', axis=1).dropna(how='all', axis=0)
 
    existing_vars = [col for col in blueprint_vars if col in df.columns]
    if existing_vars:
        df = df[existing_vars].copy()
 
    # Standardize headers to lower_snake_case first
    clean_headers = []
    for col in df.columns:
        c = col.lower().replace(' ', '_')
        c = re.sub(r'[^a-z0-9_]', '', c)
        clean_headers.append(c if c else f"field_{df.columns.get_loc(col)}")
    df.columns = clean_headers
 
    # Clean cell whitespaces and handle empty cells safely
    for col in df.columns:
        df[col] = df[col].astype(str).str.strip()
 
    # Drop rows where primary identifiers are blank text or missing
    if 'execution_name' in df.columns:
        df = df[df['execution_name'] != '']
        df = df[~df['execution_name'].str.contains(r'\?', regex=True, na=False)]
 
    if 'job_name' in df.columns:
        df = df[df['job_name'] != '']
        df = df[~df['job_name'].str.contains(r'\?', regex=True, na=False)]
 
    # Convert metric string columns into actual numeric floating/int types
    numeric_cols = ['duration_seconds', 'row_count', 'duration_seconds_log', 'row_count_metric']
    for col in df.columns:
        if any(num_name in col for num_name in numeric_cols):
            df[col] = pd.to_numeric(df[col], errors='coerce')
 
    # Turn any remaining blank strings ("") across ALL text columns into true database NULLs
    df = df.replace(r'^\s*$', np.nan, regex=True)
    df = df.where(pd.notnull(df), None)
 
    return df
 
 
def main():
    step = "connecting to Google Sheets / BigQuery"
    try:
        print("🔄 Step 1: Connecting live via authorized Service Account keys...")
        bq_creds = service_account.Credentials.from_service_account_file(KEY_FILE)
        bq_client = bigquery.Client(credentials=bq_creds, project=GCP_PROJECT_ID)
 
        scopes = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
        sheet_creds = ServiceAccountCredentials.from_json_keyfile_name(KEY_FILE, scopes)
        gc = gspread.authorize(sheet_creds)
 
        spreadsheet = gc.open_by_key(SPREADSHEET_ID)
        sheet1 = spreadsheet.worksheet(DICT_TAB_1)
        sheet2 = spreadsheet.worksheet(DICT_TAB_2)
        sheet3 = spreadsheet.worksheet(LOG_TAB_1)
        sheet4 = spreadsheet.worksheet(LOG_TAB_2)
 
        step = "parsing data dictionary blueprints"
        print("🔍 Step 2: Parsing data dictionary blueprints...")
        original_columns_tab3 = extract_blueprint_columns(sheet1)
        original_columns_tab4 = extract_blueprint_columns(sheet2)
 
        step = "cleaning sheet data"
        print("🧹 Step 3: Running pristine filters and data type enforcement...")
        df3 = clean_log_sheet(sheet3, original_columns_tab3)
        df4 = clean_log_sheet(sheet4, original_columns_tab4)
 
        step = "checking for failed Cloud Run executions"
        check_for_failed_runs(df3, label="tab3")
        check_for_failed_runs(df4, label="tab4")
 
        step = "merging datasets"
        merge_keys = ['date_taipei', 'job_name', 'python_file', 'execution_name']
        actual_keys = [key for key in merge_keys if key in df3.columns and key in df4.columns]
        print(f"🔗 Executing database inner-join across keys: {actual_keys}...")
        df_unified = pd.merge(df3, df4, on=actual_keys, how='inner', suffixes=('_log', '_metric'))
 
        step = "loading to BigQuery"
        destination_table = f"{GCP_PROJECT_ID}.{BQ_DATASET_ID}.{BQ_TABLE_ID}"
        print(f"🚀 Streaming typed metrics master to BigQuery -> {destination_table}")
        job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE", autodetect=True)
        load_job = bq_client.load_table_from_dataframe(df_unified, destination_table, job_config=job_config)
        load_job.result()
 
        print(f"\n🎉 PIPELINE SUCCESSFUL! Clean numeric metrics are live in BigQuery!")
        print(f"   Total Perfect Rows Loaded: {len(df_unified)}")
 
    except Exception as e:
        tb = traceback.format_exc()
        subject = f"[ALERT] Han Log pipeline crashed at: {step}"
        body = f"The pipeline itself crashed during step: {step}\n\nError: {e}\n\nTraceback:\n{tb}"
        print(f"❌ BigQuery Automation Failed. Error: {e}", file=sys.stderr)
        send_email_alert(subject, body)
        sys.exit(1)
 
 
if __name__ == "__main__":
    main()