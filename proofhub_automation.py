# proofhub_automation.py
import requests
import pandas as pd
import time
import ast
import os
import sys
import json
from collections import deque
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload
from googleapiclient.errors import HttpError

# ================= CONFIGURATION =================
COMPANY_NAME = "srvmedia"
API_KEY = os.getenv('PROOFHUB_API_KEY')               # GitHub secret
USER_AGENT = os.getenv('PROOFHUB_USER_AGENT', 'TimesheetSync')   # GitHub secret
DATE_FROM = '2025-01-01'                               # entries before this date are dropped (intentional)

OUTPUT_FILENAME = "All Projects Timesheet.csv"
MAPPING_SHEET_NAME = "ProofHub Client Mapping"         # native Google Sheet in the same Drive folder
MAPPING_HEADERS = ["ProofHub Project ID", "ProofHub Project Name", "Client Name"]

# ProofHub limit: 25 requests per 10 seconds per account + IP. We stay at 20.
RATE_LIMIT_REQUESTS = 20
RATE_LIMIT_WINDOW = 10.0
MAX_RETRIES = 8
REQUEST_TIMEOUT = 60

headers = {
    "X-API-KEY": API_KEY or "",
    "User-Agent": USER_AGENT,
    "Accept": "application/json"
}

base_url = f"https://{COMPANY_NAME}.proofhub.com/api/v3"


# ================= GOOGLE AUTH =================
def get_google_credentials():
    service_account_json = os.environ.get('GOOGLE_SERVICE_ACCOUNT_KEY')
    if not service_account_json:
        print("❌ GOOGLE_SERVICE_ACCOUNT_KEY is missing!")
        return None
    try:
        info = json.loads(service_account_json)
    except json.JSONDecodeError as e:
        print(f"❌ GOOGLE_SERVICE_ACCOUNT_KEY is not valid JSON: {e}")
        return None
    return service_account.Credentials.from_service_account_info(
        info, scopes=['https://www.googleapis.com/auth/drive']
    )


# ================= CLIENT MAPPING (Google Sheet) =================
def normalise_id(value):
    """Sheet cells may come back as int, float or text - always compare IDs as plain digit strings."""
    if value is None:
        return ''
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = str(value).strip()
    if text.endswith('.0') and text[:-2].isdigit():
        text = text[:-2]
    return text


def find_or_create_mapping_sheet(drive, folder_id):
    query = (f"name='{MAPPING_SHEET_NAME}' and '{folder_id}' in parents and trashed=false "
             f"and mimeType='application/vnd.google-apps.spreadsheet'")
    found = drive.files().list(
        q=query, fields='files(id, name)',
        supportsAllDrives=True, includeItemsFromAllDrives=True
    ).execute().get('files', [])

    if len(found) > 1:
        ids = ', '.join(f['id'] for f in found)
        raise RuntimeError(f"Found {len(found)} Google Sheets named '{MAPPING_SHEET_NAME}' in the folder "
                           f"({ids}). Keep only one.")
    if found:
        return found[0]['id'], False

    created = drive.files().create(
        body={'name': MAPPING_SHEET_NAME, 'parents': [folder_id],
              'mimeType': 'application/vnd.google-apps.spreadsheet'},
        fields='id', supportsAllDrives=True
    ).execute()
    return created['id'], True


def sync_client_mapping(projects):
    """
    Reads the mapping sheet and keeps it in step with ProofHub:
      - new project IDs are appended (Client Name left blank)
      - if a project was renamed in ProofHub, only its name cell is updated
      - Client Name cells are never written, rows are never deleted
    Returns {project_id: client_name} for rows where Client Name is filled in.
    """
    folder_id = os.getenv('GOOGLE_DRIVE_FOLDER_ID')
    if not folder_id:
        raise RuntimeError("GOOGLE_DRIVE_FOLDER_ID is missing")
    creds = get_google_credentials()
    if creds is None:
        raise RuntimeError("Google credentials unavailable")

    drive = build('drive', 'v3', credentials=creds, cache_discovery=False)
    sheets = build('sheets', 'v4', credentials=creds, cache_discovery=False)

    sheet_id, created = find_or_create_mapping_sheet(drive, folder_id)
    if created:
        print(f"   🆕 Created mapping sheet '{MAPPING_SHEET_NAME}'")

    meta = sheets.spreadsheets().get(spreadsheetId=sheet_id, fields='sheets.properties.title').execute()
    tab = meta['sheets'][0]['properties']['title']
    tab_ref = "'" + tab.replace("'", "''") + "'"

    rows = sheets.spreadsheets().values().get(
        spreadsheetId=sheet_id, range=f"{tab_ref}!A:C",
        valueRenderOption='UNFORMATTED_VALUE'
    ).execute().get('values', [])

    if not rows:
        sheets.spreadsheets().values().update(
            spreadsheetId=sheet_id, range=f"{tab_ref}!A1:C1",
            valueInputOption='RAW', body={'values': [MAPPING_HEADERS]}
        ).execute()
        rows = [MAPPING_HEADERS]

    existing = {}   # project_id -> (sheet row number, name in sheet, client name)
    for row_number, row in enumerate(rows[1:], start=2):
        row = list(row) + [''] * (3 - len(row))
        pid = normalise_id(row[0])
        if pid and pid not in existing:
            existing[pid] = (row_number, str(row[1] or '').strip(), str(row[2] or '').strip())

    new_rows, renames = [], []
    for pid, project in projects.items():
        name = str(project.get('title') or project.get('name') or '').strip()
        if pid not in existing:
            new_rows.append([pid, name, ''])
        elif name and existing[pid][1] != name:
            renames.append({'range': f"{tab_ref}!B{existing[pid][0]}", 'values': [[name]]})

    if renames:
        sheets.spreadsheets().values().batchUpdate(
            spreadsheetId=sheet_id,
            body={'valueInputOption': 'RAW', 'data': renames}
        ).execute()
    if new_rows:
        sheets.spreadsheets().values().append(
            spreadsheetId=sheet_id, range=f"{tab_ref}!A:C",
            valueInputOption='RAW', insertDataOption='INSERT_ROWS',
            body={'values': new_rows}
        ).execute()

    mapping = {pid: client for pid, (_, _, client) in existing.items() if client}
    print(f"   ✅ Mapping sheet: {len(existing)} rows, {len(mapping)} mapped, "
          f"{len(new_rows)} new projects added, {len(renames)} names updated")
    return mapping


# ================= GOOGLE DRIVE UPLOAD =================
def upload_to_google_drive(file_path, folder_id):
    """Upload (or replace) the CSV in the Shared Drive folder"""
    try:
        print(f"📤 Uploading {file_path} ({os.path.getsize(file_path) / 1024:.1f} KB) to Shared Drive...")
        creds = get_google_credentials()
        if creds is None:
            return False
        service = build('drive', 'v3', credentials=creds, cache_discovery=False)

        try:
            service.files().get(fileId=folder_id, fields='id', supportsAllDrives=True).execute()
        except Exception as e:
            print(f"❌ Cannot access the Drive folder: {e}")
            print("   Check the service account is a Content manager on the Shared Drive and the folder ID is right.")
            return False

        media = MediaFileUpload(file_path, mimetype='text/csv', resumable=True)
        response = service.files().list(
            q=f"name='{OUTPUT_FILENAME}' and '{folder_id}' in parents and trashed=false",
            fields='files(id, name)', supportsAllDrives=True, includeItemsFromAllDrives=True
        ).execute()

        if response.get('files'):
            file_id = response['files'][0]['id']
            service.files().update(fileId=file_id, media_body=media, supportsAllDrives=True).execute()
            print("✅ Updated existing CSV in Shared Drive")
        else:
            service.files().create(
                body={'name': OUTPUT_FILENAME, 'parents': [folder_id]},
                media_body=media, fields='id', supportsAllDrives=True
            ).execute()
            print("✅ Created new CSV in Shared Drive")
        return True

    except HttpError as error:
        try:
            msg = json.loads(error.content.decode('utf-8')).get('error', {}).get('message', str(error))
        except Exception:
            msg = str(error)
        print(f'❌ Google Drive API error: {msg}')
        return False
    except Exception as e:
        print(f'❌ Unexpected error: {type(e).__name__}: {e}')
        return False


# ================= PROOFHUB API (rate limit + retry) =================
_request_times = deque()


def _wait_for_slot():
    """Sliding-window limiter: never more than RATE_LIMIT_REQUESTS in any RATE_LIMIT_WINDOW seconds."""
    while True:
        now = time.monotonic()
        while _request_times and now - _request_times[0] >= RATE_LIMIT_WINDOW:
            _request_times.popleft()
        if len(_request_times) < RATE_LIMIT_REQUESTS:
            _request_times.append(now)
            return
        time.sleep(RATE_LIMIT_WINDOW - (now - _request_times[0]) + 0.05)


def api_get(endpoint, params=None):
    """
    GET a ProofHub endpoint. Retries 429 (honouring Retry-After), 5xx and network errors.
    Returns (data, None) on success, (None, error_text) on failure. Never fails silently.
    """
    url = f"{base_url}/{endpoint}"
    last_error = ''
    for attempt in range(1, MAX_RETRIES + 1):
        _wait_for_slot()
        try:
            r = requests.get(url, headers=headers, params=params, timeout=REQUEST_TIMEOUT)
        except requests.RequestException as e:
            last_error = f"network error {type(e).__name__}"
            wait = min(5 * attempt, 60)
            print(f"   ⚠️  {endpoint} {params or ''} → {last_error} | retry {attempt}/{MAX_RETRIES} in {wait}s")
            time.sleep(wait)
            continue

        if r.status_code == 200:
            try:
                return r.json(), None
            except ValueError:
                last_error = "HTTP 200 but invalid JSON"
                wait = min(5 * attempt, 60)
                print(f"   ⚠️  {endpoint} {params or ''} → {last_error} | retry {attempt}/{MAX_RETRIES} in {wait}s")
                time.sleep(wait)
                continue

        if r.status_code == 429:
            try:
                wait = max(int(float(r.headers.get('Retry-After', 15))), 1)
            except ValueError:
                wait = 15
            last_error = "HTTP 429 rate limited"
            print(f"   ⏳ {endpoint} {params or ''} → 429, waiting {wait}s (retry {attempt}/{MAX_RETRIES})")
            time.sleep(wait)
            continue

        if r.status_code >= 500:
            last_error = f"HTTP {r.status_code}"
            wait = min(10 * attempt, 120)
            print(f"   ⚠️  {endpoint} {params or ''} → {last_error} | retry {attempt}/{MAX_RETRIES} in {wait}s")
            time.sleep(wait)
            continue

        # Other 4xx: retrying won't help
        return None, f"HTTP {r.status_code}"

    return None, f"gave up after {MAX_RETRIES} retries ({last_error})"


def extract_list(data, keys):
    """Pull the list of records out of a response. Returns None if the shape is unexpected."""
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for k in keys:
            if isinstance(data.get(k), list):
                return data[k]
    return None


def fetch_list(endpoint, keys, params=None, max_pages=1000):
    """
    Page through an endpoint until a page is empty or brings nothing new
    (projects/people/timesheets ignore ?page and resend the same list; time entries
    really paginate, 500 per page). Returns (items, error). On error, items holds
    whatever was fetched before the failure.
    """
    all_items, seen = [], set()
    page = 1
    while page <= max_pages:
        p = {'page': page}
        if params:
            p.update(params)
        data, err = api_get(endpoint, p)
        if err:
            return all_items, f"page {page}: {err}"

        items = extract_list(data, keys)
        if items is None:
            shape = list(data.keys())[:10] if isinstance(data, dict) else type(data).__name__
            return all_items, f"page {page}: unexpected response shape {shape}"
        if not items:
            break

        new, has_ids = [], False
        for it in items:
            item_id = it.get('id') if isinstance(it, dict) else None
            if item_id is None:
                new.append(it)
                continue
            has_ids = True
            if str(item_id) not in seen:
                seen.add(str(item_id))
                new.append(it)

        if has_ids and not any(isinstance(it, dict) and it.get('id') is not None for it in new):
            break  # page repeated what we already have
        all_items.extend(new)
        if not has_ids:
            break  # can't detect repeats without IDs, so don't risk looping
        page += 1

    return all_items, None


def extract_id_from_field(field_value):
    """Extract ID from field that might be dict/JSON string"""
    if field_value is None:
        return None
    try:
        if isinstance(field_value, dict):
            return str(field_value['id']) if field_value.get('id') is not None else None
        if pd.isna(field_value):
            return None
        if isinstance(field_value, str) and field_value.strip().startswith('{'):
            field_dict = ast.literal_eval(field_value.strip())
            if isinstance(field_dict, dict) and field_dict.get('id') is not None:
                return str(field_dict['id'])
    except Exception:
        pass
    return None


def fetch_reference(endpoint, keys, params=None, label=None):
    """Reference data must be complete, otherwise the whole output is wrong - stop the run."""
    label = label or endpoint
    items, err = fetch_list(endpoint, keys, params)
    if err:
        print(f"❌ Could not fetch {label}: {err}")
        print("   Stopping without overwriting the existing file in Drive.")
        sys.exit(1)
    print(f"   ✅ {label}: {len(items)}")
    return items


# ================= MAIN FUNCTION =================
# Note: the repo is public, so the log prints project IDs only, never project or client names.
def main():
    print("🚀 STARTING PROOFHUB AUTOMATION")
    print("=" * 70)

    if not API_KEY:
        print("❌ PROOFHUB_API_KEY environment variable is not set")
        sys.exit(1)

    failures = []

    # ---------- Reference data ----------
    print("📥 Downloading reference data...")
    people = fetch_reference("people", ["people", "data", "items", "users"], label="people")
    roles = fetch_reference("roles", ["roles", "data", "items"], label="roles")
    categories = fetch_reference("categories", ["categories", "data", "items"], label="categories")
    active_projects = fetch_reference("projects", ["projects", "data", "items"], label="projects (active)")
    archived_projects = fetch_reference("projects", ["projects", "data", "items"],
                                        params={"archived": "true"}, label="projects (archived)")

    role_mapping = {str(r['id']): r.get('name', '') for r in roles if isinstance(r, dict) and r.get('id') is not None}
    category_mapping = {str(c['id']): c.get('name', '') for c in categories if isinstance(c, dict) and c.get('id') is not None}

    people_by_id = {}
    for p in people:
        if not isinstance(p, dict) or p.get('id') is None:
            continue
        full_name = f"{str(p.get('first_name') or '').strip()} {str(p.get('last_name') or '').strip()}".strip()
        role_id = extract_id_from_field(p.get('role'))
        people_by_id[str(p['id'])] = {
            'name': full_name or p.get('name', '') or '',
            'role': role_mapping.get(role_id, '') if role_id else '',
            'email': p.get('email', '') or '',
        }

    def get_employee_info(creator_id):
        person = people_by_id.get(str(creator_id))
        if person:
            return person['name'], person['role'], person['email']
        return '', '', ''

    # Merge active + archived projects
    projects = {}
    for p in active_projects + archived_projects:
        if isinstance(p, dict) and p.get('id') is not None and str(p['id']) not in projects:
            projects[str(p['id'])] = p
    print(f"   📦 Total unique projects: {len(projects)}")

    # ---------- Client mapping sheet ----------
    print("\n🗂️  Syncing client mapping sheet...")
    try:
        client_mapping = sync_client_mapping(projects)
    except Exception as e:
        print(f"❌ Client mapping sheet failed: {type(e).__name__}: {e}")
        print("   Stopping without overwriting the existing file in Drive.")
        sys.exit(1)

    project_info_dict = {}
    for project_id_str, row in projects.items():
        project_name = row.get('title') or row.get('name') or f'Project_{project_id_str}'
        category_id = extract_id_from_field(row.get('category'))
        project_info_dict[project_id_str] = {
            'name': project_name,
            'category_name': category_mapping.get(category_id, '') if category_id else '',
            'start_date': str(row.get('start_date') or '').split('T')[0],
            'end_date': str(row.get('end_date') or '').split('T')[0],
            # Mapped client name, or the project's own name until it is mapped
            'client_name': client_mapping.get(project_id_str) or project_name,
        }

    # ---------- Time entries ----------
    print("\n⏱️  Fetching timesheets and time entries...")
    all_time_entries = []
    total = len(projects)

    for i, (project_id_str, project) in enumerate(projects.items(), start=1):
        project_id = project['id']
        details = project_info_dict[project_id_str]
        label = f"  [{i}/{total}] project {project_id}"

        timesheets, err = fetch_list(f"projects/{project_id}/timesheets", ["timesheets", "data", "items"])
        if err:
            failures.append({'project_id': project_id, 'stage': 'timesheets', 'timesheet_id': '', 'error': err})
            print(f"{label} ❌ timesheets failed: {err}")
            continue

        project_entries = 0
        for ts in timesheets:
            timesheet_id = ts.get('id') if isinstance(ts, dict) else None
            if not timesheet_id:
                continue

            entries, err = fetch_list(f"projects/{project_id}/timesheets/{timesheet_id}/time",
                                      ["time_entries", "time", "data", "items"])
            if err:
                failures.append({'project_id': project_id, 'stage': 'time entries',
                                 'timesheet_id': timesheet_id, 'error': err})
                print(f"{label} ❌ timesheet {timesheet_id} entries failed "
                      f"(kept {len(entries)} fetched before the error): {err}")

            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                entry_date = str(entry.get('date') or '')
                if not entry_date or entry_date < DATE_FROM:
                    continue

                creator_id = None
                employee_name, emp_role, emp_email = '', '', ''
                if isinstance(entry.get('creator'), dict):
                    creator_id = entry['creator'].get('id', '')
                    if creator_id:
                        employee_name, emp_role, emp_email = get_employee_info(creator_id)

                entry['creator_id'] = creator_id
                entry['employee_name'] = employee_name
                entry['emp_role'] = emp_role
                entry['Email Address'] = emp_email
                entry['project_id'] = project_id
                entry['project_name'] = details['name']
                entry['category_name'] = details['category_name']
                entry['project_start_date'] = details['start_date']
                entry['project_end_date'] = details['end_date']
                entry['client_name'] = details['client_name']
                entry['timesheet_id'] = timesheet_id
                entry['timesheet_title'] = ts.get('title', '')

                all_time_entries.append(entry)
                project_entries += 1

        print(f"{label} → {len(timesheets)} timesheets, {project_entries} entries since {DATE_FROM}")

    # ================= PROCESS DATA =================
    if not all_time_entries:
        print("❌ No time entries found")
        return None, failures

    df = pd.DataFrame(all_time_entries)

    if 'task' in df.columns:
        def extract_task_details(task_obj):
            if isinstance(task_obj, dict):
                return {
                    'task_list_id': task_obj.get('list_id', ''),
                    'task_list_name': task_obj.get('list_name', ''),
                    'task_id': task_obj.get('task_id', ''),
                    'task_name': task_obj.get('task_name', '')
                }
            return {'task_list_id': '', 'task_list_name': '', 'task_id': '', 'task_name': ''}

        task_details = df['task'].apply(lambda x: pd.Series(extract_task_details(x)))
        df = pd.concat([df, task_details], axis=1)

    df['logged_hours'] = pd.to_numeric(df['logged_hours'], errors='coerce').fillna(0)
    df['logged_mins'] = pd.to_numeric(df['logged_mins'], errors='coerce').fillna(0)
    df['total_mins'] = (df['logged_hours'] * 60) + df['logged_mins']
    df['total_hours'] = (df['total_mins'] / 60.0).round(2)

    for col in ['project_start_date', 'project_end_date', 'date']:
        if col in df.columns:
            df[col] = df[col].astype(str).str.split('T').str[0]
            df[col] = df[col].replace(['nan', 'None', 'NaT', '<NA>'], '')

    if 'status' in df.columns:
        df['status'] = df['status'].apply(lambda x: 'billable' if str(x).lower() == 'billed' else str(x))

    # Same columns as before, so the Zoho import is unaffected
    final_columns = [
        'creator_id', 'employee_name', 'Email Address', 'emp_role', 'date', 'description',
        'logged_hours', 'logged_mins', 'total_mins', 'total_hours',
        'project_id', 'project_name', 'client_name', 'category_name',
        'project_start_date', 'project_end_date', 'status',
        'timesheet_id', 'timesheet_title',
        'task_list_id', 'task_list_name', 'task_id', 'task_name'
    ]
    existing_columns = [col for col in final_columns if col in df.columns]
    final_df = df[existing_columns].copy()

    final_df.to_csv(OUTPUT_FILENAME, index=False, encoding='utf-8')

    print(f"\n✅ DATA PROCESSING COMPLETE!")
    print(f"📊 Time entries: {len(final_df)}")
    print(f"📊 Projects with entries: {final_df['project_id'].nunique()}")
    print(f"📊 Employees with entries: {final_df['creator_id'].nunique()}")
    unmatched = final_df.loc[final_df['employee_name'].fillna('') == '', 'creator_id'].dropna().unique()
    if len(unmatched):
        print(f"⚠️  {len(unmatched)} creator IDs not found in /people (name/email blank): {list(unmatched)}")
    print(f"📁 Local file saved: {OUTPUT_FILENAME}")

    return OUTPUT_FILENAME, failures


if __name__ == "__main__":
    csv_file, failures = main()
    exit_code = 0

    if csv_file:
        print("\n📤 UPLOADING TO GOOGLE DRIVE...")
        drive_folder_id = os.getenv('GOOGLE_DRIVE_FOLDER_ID')
        if drive_folder_id:
            if upload_to_google_drive(csv_file, drive_folder_id):
                print("✅ File successfully uploaded to Google Drive!")
            else:
                print("❌ Failed to upload to Google Drive")
                exit_code = 1
        else:
            print("⚠️  No Google Drive folder ID provided. File saved locally only.")
    else:
        print("❌ No CSV file to upload")
        exit_code = 1

    if failures:
        print("\n" + "=" * 70)
        print(f"❌ {len(failures)} FETCH FAILURE(S) - data below is MISSING or PARTIAL in this run:")
        print("=" * 70)
        for f in failures:
            ts = f" timesheet {f['timesheet_id']}" if f['timesheet_id'] else ''
            print(f"  • project {f['project_id']} [{f['stage']}{ts}] → {f['error']}")
        exit_code = 1
    else:
        print("\n✅ All projects and timesheets fetched with no failures.")

    sys.exit(exit_code)
