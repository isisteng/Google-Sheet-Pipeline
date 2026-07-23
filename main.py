import os
import re
from flask import Flask
import pandas as pd
import numpy as np
import gspread
from oauth2client.service_account import ServiceAccountCredentials
from google.oauth2 import service_account
from google.cloud import bigquery

app = Flask(__name__)

@app.route("/run-pipeline", methods=["POST", "GET"])
def trigger_pipeline():
    # === CONFIGURATION ===
    SPREADSHEET_ID    = os.environ.get("SPREADSHEET_ID")
    GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
    BQ_DATASET_ID = os.environ.get("BQ_DATASET_ID", "audit_logs")
    BQ_TABLE_ID = os.environ.get("BQ_TABLE_ID", "unified_event_logs")
    KEY_FILE = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "credentials.json")

    try:
        print("🔄 Step 1: Connecting live via authorized Service Account keys...")
        bq_creds = service_account.Credentials.from_service_account_file(KEY_FILE)
        bq_client = bigquery.Client(credentials=bq_creds, project=GCP_PROJECT_ID)

        scopes = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
        sheet_creds = ServiceAccountCredentials.from_json_keyfile_name(KEY_FILE, scopes)
        gc = gspread.authorize(sheet_creds)

        spreadsheet = gc.open_by_key(SPREADSHEET_ID)
        all_sheets = spreadsheet.worksheets()
        sheet1, sheet2, sheet3, sheet4 = all_sheets[0], all_sheets[1], all_sheets[2], all_sheets[3]

        # 2. EXTRACT SCHEMA BLUEPRINTS
        print("🔍 Step 2: Parsing data dictionary blueprints...")
        def extract_blueprint_columns(sheet):
            matrix = sheet.get_all_values()
            df_meta = pd.DataFrame(matrix[1:], columns=matrix[0])
            df_meta.columns = df_meta.columns.str.strip()
            if '欄位' in df_meta.columns:
                fields = df_meta['欄位'].astype(str).str.strip()
                return [f for f in fields if f and not re.match(r'^\d+\.', f)]
            return []

        original_columns_tab3 = extract_blueprint_columns(sheet1)
        original_columns_tab4 = extract_blueprint_columns(sheet2)

        # 3. ADVANCED CLEANING ENGINE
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
                
            clean_headers = []
            for col in df.columns:
                c = col.lower().replace(' ', '_')
                c = re.sub(r'[^a-z0-9_]', '', c)
                clean_headers.append(c if c else f"field_{df.columns.get_loc(col)}")
            df.columns = clean_headers
            
            for col in df.columns: 
                df[col] = df[col].astype(str).str.strip()
            
            # Drop empty row identifiers and corrupted question marks
            if 'execution_name' in df.columns:
                df = df[df['execution_name'] != '']
                df = df[~df['execution_name'].str.contains(r'\?', regex=True, na=False)]
            if 'job_name' in df.columns:
                df = df[df['job_name'] != '']
                df = df[~df['job_name'].str.contains(r'\?', regex=True, na=False)]

            # Force strict numeric metrics formatting
            numeric_cols = ['duration_seconds', 'row_count', 'duration_seconds_log', 'row_count_metric']
            for col in df.columns:
                if any(num_name in col for num_name in numeric_cols):
                    df[col] = pd.to_numeric(df[col], errors='coerce')

            # Group error message sentences automatically
            # if 'message' in df.columns:
            #     df['error_group'] = 'Other Backend Errors'
            #     df.loc[df['message'].str.contains('permission|CUSTOMER_NOT_ENABLED|grpc_status:7', case=False, na=False), 'error_group'] = 'Google Ads Permission Denied'
            #     df.loc[df['message'].str.contains('timeout|408|deadline', case=False, na=False), 'error_group'] = 'Network Timeout'
            #     df.loc[df['message'].isna() | (df['message'] == ''), 'error_group'] = 'No Error (Success)'

            df = df.replace(r'^\s*$', np.nan, regex=True)
            df = df.where(pd.notnull(df), None)
            return df

        print("🧹 Step 3: Running data filters and error grouping...")
        df3 = clean_log_sheet(sheet3, original_columns_tab3)
        df4 = clean_log_sheet(sheet4, original_columns_tab4)

        merge_keys = ['date_taipei', 'job_name', 'python_file', 'execution_name']
        actual_keys = [key for key in merge_keys if key in df3.columns and key in df4.columns]
        df_unified = pd.merge(df3, df4, on=actual_keys, how='inner', suffixes=('_log', '_metric'))

        # 4. CODEX ANTI-DUPLICATE APPEND LOGIC
        destination_table = f"{GCP_PROJECT_ID}.{BQ_DATASET_ID}.{BQ_TABLE_ID}"
        print("🔍 Step 4: Comparing BigQuery history to isolate new updates...")
        
        query = f"SELECT execution_name FROM `{destination_table}`"
        query_job = bq_client.query(query)
        existing_ids = set(row.execution_name for row in query_job.result())
        
        if 'execution_name' in df_unified.columns and len(existing_ids) > 0:
            df_new_rows = df_unified[~df_unified['execution_name'].isin(existing_ids)]
        else:
            df_new_rows = df_unified

        if df_new_rows.empty:
            print("😴 No new updates found. Database is completely up to date.")
            return {"status": "success", "message": "Database up to date. 0 new rows added."}, 200
            
        print(f"🚀 Streaming {len(df_new_rows)} fresh records securely to BigQuery...")
        job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND", autodetect=True)
        load_job = bq_client.load_table_from_dataframe(df_new_rows, destination_table, job_config=job_config)
        load_job.result()
        
        return {"status": "success", "inserted_rows": len(df_new_rows)}, 200

    except Exception as e:
        print(f"❌ Automation Error: {str(e)}")
        return {"status": "error", "message": str(e)}, 500

if __name__ == "__main__":
    app.run(debug=False, host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))