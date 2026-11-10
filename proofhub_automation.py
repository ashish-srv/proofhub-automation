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
API_KEY = os.getenv('PROOFHUB_API_KEY')
USER_AGENT = os.getenv('PROOFHUB_USER_AGENT', 'TimesheetSync')
DATE_FROM = '2025-01-01'

OUTPUT_FILENAME = "All Projects Timesheet.csv"
MAPPING_SHEET_NAME = "ProofHub Client Mapping"
MAPPING_HEADERS = [
    "ProofHub Project ID",
    "ProofHub Project Name",
    "Client Name"
]

# ProofHub limit: 25 requests per 10 seconds per account + IP.
# This script stays at 20 requests per 10 seconds.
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
        info,
        scopes=['https://www.googleapis.com/auth/drive']
    )


# ================= CLIENT MAPPING =================
def normalise_id(value):
    """
    Google Sheet cells may return IDs as integers, floats or text.
    Convert them to consistent strings for comparison.
    """
    if value is None:
        return ''

    if isinstance(value, float) and value.is_integer():
        return str(int(value))

    text = str(value).strip()

    if text.endswith('.0') and text[:-2].isdigit():
        text = text[:-2]

    return text


def find_or_create_mapping_sheet(drive, folder_id):
    query = (
        f"name='{MAPPING_SHEET_NAME}' "
        f"and '{folder_id}' in parents "
        f"and trashed=false "
        f"and mimeType='application/vnd.google-apps.spreadsheet'"
    )

    found = drive.files().list(
        q=query,
        fields='files(id, name)',
        supportsAllDrives=True,
        includeItemsFromAllDrives=True
    ).execute().get('files', [])

    if len(found) > 1:
        ids = ', '.join(file['id'] for file in found)

        raise RuntimeError(
            f"Found {len(found)} Google Sheets named "
            f"'{MAPPING_SHEET_NAME}' in the folder ({ids}). "
            f"Keep only one."
        )

    if found:
        return found[0]['id'], False

    created = drive.files().create(
        body={
            'name': MAPPING_SHEET_NAME,
            'parents': [folder_id],
            'mimeType': 'application/vnd.google-apps.spreadsheet'
        },
        fields='id',
        supportsAllDrives=True
    ).execute()

    return created['id'], True


def sync_client_mapping(projects):
    """
    Read the client-mapping sheet and keep it synchronized with ProofHub.

    - New ProofHub project IDs are added automatically.
    - Client Name remains blank for new projects.
    - If a project is renamed, only its project-name cell is updated.
    - Client Name cells are never changed by this script.
    - Existing rows are never deleted.

    Returns:
        Dictionary in the format:
        {project_id: client_name}

        Only projects with a manually filled Client Name are returned.
    """
    folder_id = os.getenv('GOOGLE_DRIVE_FOLDER_ID')

    if not folder_id:
        raise RuntimeError("GOOGLE_DRIVE_FOLDER_ID is missing")

    creds = get_google_credentials()

    if creds is None:
        raise RuntimeError("Google credentials unavailable")

    drive = build(
        'drive',
        'v3',
        credentials=creds,
        cache_discovery=False
    )

    sheets = build(
        'sheets',
        'v4',
        credentials=creds,
        cache_discovery=False
    )

    sheet_id, created = find_or_create_mapping_sheet(
        drive,
        folder_id
    )

    if created:
        print(
            f"   🆕 Created mapping sheet "
            f"'{MAPPING_SHEET_NAME}'"
        )

    meta = sheets.spreadsheets().get(
        spreadsheetId=sheet_id,
        fields='sheets.properties.title'
    ).execute()

    tab = meta['sheets'][0]['properties']['title']
    tab_ref = "'" + tab.replace("'", "''") + "'"

    rows = sheets.spreadsheets().values().get(
        spreadsheetId=sheet_id,
        range=f"{tab_ref}!A:C",
        valueRenderOption='UNFORMATTED_VALUE'
    ).execute().get('values', [])

    if not rows:
        sheets.spreadsheets().values().update(
            spreadsheetId=sheet_id,
            range=f"{tab_ref}!A1:C1",
            valueInputOption='RAW',
            body={'values': [MAPPING_HEADERS]}
        ).execute()

        rows = [MAPPING_HEADERS]

    # project_id -> (sheet row number, project name, client name)
    existing = {}

    for row_number, row in enumerate(rows[1:], start=2):
        row = list(row) + [''] * (3 - len(row))

        project_id = normalise_id(row[0])

        if project_id and project_id not in existing:
            existing[project_id] = (
                row_number,
                str(row[1] or '').strip(),
                str(row[2] or '').strip()
            )

    new_rows = []
    renames = []

    for project_id, project in projects.items():
        project_name = str(
            project.get('title')
            or project.get('name')
            or ''
        ).strip()

        if project_id not in existing:
            new_rows.append([
                project_id,
                project_name,
                ''
            ])

        elif project_name and existing[project_id][1] != project_name:
            renames.append({
                'range': f"{tab_ref}!B{existing[project_id][0]}",
                'values': [[project_name]]
            })

    if renames:
        sheets.spreadsheets().values().batchUpdate(
            spreadsheetId=sheet_id,
            body={
                'valueInputOption': 'RAW',
                'data': renames
            }
        ).execute()

    if new_rows:
        sheets.spreadsheets().values().append(
            spreadsheetId=sheet_id,
            range=f"{tab_ref}!A:C",
            valueInputOption='RAW',
            insertDataOption='INSERT_ROWS',
            body={'values': new_rows}
        ).execute()

    mapping = {
        project_id: client_name
        for project_id, (_, _, client_name) in existing.items()
        if client_name
    }

    print(
        f"   ✅ Mapping sheet: "
        f"{len(existing)} rows, "
        f"{len(mapping)} mapped, "
        f"{len(new_rows)} new projects added, "
        f"{len(renames)} names updated"
    )

    return mapping


# ================= GOOGLE DRIVE UPLOAD =================
def upload_to_google_drive(file_path, folder_id):
    """Upload or replace the CSV in the Shared Drive folder."""

    try:
        file_size_kb = os.path.getsize(file_path) / 1024

        print(
            f"📤 Uploading {file_path} "
            f"({file_size_kb:.1f} KB) to Shared Drive..."
        )

        creds = get_google_credentials()

        if creds is None:
            return False

        service = build(
            'drive',
            'v3',
            credentials=creds,
            cache_discovery=False
        )

        try:
            service.files().get(
                fileId=folder_id,
                fields='id',
                supportsAllDrives=True
            ).execute()

        except Exception as e:
            print(f"❌ Cannot access the Drive folder: {e}")
            print(
                "   Check that the service account is a Content "
                "manager on the Shared Drive and the folder ID is correct."
            )
            return False

        media = MediaFileUpload(
            file_path,
            mimetype='text/csv',
            resumable=True
        )

        response = service.files().list(
            q=(
                f"name='{OUTPUT_FILENAME}' "
                f"and '{folder_id}' in parents "
                f"and trashed=false"
            ),
            fields='files(id, name)',
            supportsAllDrives=True,
            includeItemsFromAllDrives=True
        ).execute()

        if response.get('files'):
            file_id = response['files'][0]['id']

            service.files().update(
                fileId=file_id,
                media_body=media,
                supportsAllDrives=True
            ).execute()

            print("✅ Updated existing CSV in Shared Drive")

        else:
            service.files().create(
                body={
                    'name': OUTPUT_FILENAME,
                    'parents': [folder_id]
                },
                media_body=media,
                fields='id',
                supportsAllDrives=True
            ).execute()

            print("✅ Created new CSV in Shared Drive")

        return True

    except HttpError as error:
        try:
            error_content = error.content.decode('utf-8')
            error_data = json.loads(error_content)

            message = error_data.get(
                'error',
                {}
            ).get(
                'message',
                str(error)
            )

        except Exception:
            message = str(error)

        print(f"❌ Google Drive API error: {message}")
        return False

    except Exception as e:
        print(
            f"❌ Unexpected error: "
            f"{type(e).__name__}: {e}"
        )
        return False


# ================= PROOFHUB API =================
_request_times = deque()


def _wait_for_slot():
    """
    Sliding-window rate limiter.

    Never send more than RATE_LIMIT_REQUESTS requests during
    RATE_LIMIT_WINDOW seconds.
    """
    while True:
        now = time.monotonic()

        while (
            _request_times
            and now - _request_times[0] >= RATE_LIMIT_WINDOW
        ):
            _request_times.popleft()

        if len(_request_times) < RATE_LIMIT_REQUESTS:
            _request_times.append(now)
            return

        wait_time = (
            RATE_LIMIT_WINDOW
            - (now - _request_times[0])
            + 0.05
        )

        time.sleep(wait_time)


def api_get(endpoint, params=None):
    """
    Send a GET request to a ProofHub API endpoint.

    Retries:
    - Rate-limit responses
    - Server errors
    - Network errors

    Returns:
        (data, None) on success
        (None, error_message) on failure
    """
    url = f"{base_url}/{endpoint}"
    last_error = ''

    for attempt in range(1, MAX_RETRIES + 1):
        _wait_for_slot()

        try:
            response = requests.get(
                url,
                headers=headers,
                params=params,
                timeout=REQUEST_TIMEOUT
            )

        except requests.RequestException as e:
            last_error = (
                f"network error {type(e).__name__}"
            )

            wait_time = min(5 * attempt, 60)

            print(
                f"   ⚠️  {endpoint} {params or ''} → "
                f"{last_error} | retry {attempt}/{MAX_RETRIES} "
                f"in {wait_time}s"
            )

            time.sleep(wait_time)
            continue

        if response.status_code == 200:
            try:
                return response.json(), None

            except ValueError:
                last_error = "HTTP 200 but invalid JSON"
                wait_time = min(5 * attempt, 60)

                print(
                    f"   ⚠️  {endpoint} {params or ''} → "
                    f"{last_error} | retry {attempt}/{MAX_RETRIES} "
                    f"in {wait_time}s"
                )

                time.sleep(wait_time)
                continue

        if response.status_code == 429:
            try:
                wait_time = max(
                    int(float(
                        response.headers.get(
                            'Retry-After',
                            15
                        )
                    )),
                    1
                )

            except ValueError:
                wait_time = 15

            last_error = "HTTP 429 rate limited"

            print(
                f"   ⏳ {endpoint} {params or ''} → "
                f"429, waiting {wait_time}s "
                f"(retry {attempt}/{MAX_RETRIES})"
            )

            time.sleep(wait_time)
            continue

        if response.status_code >= 500:
            last_error = f"HTTP {response.status_code}"
            wait_time = min(10 * attempt, 120)

            print(
                f"   ⚠️  {endpoint} {params or ''} → "
                f"{last_error} | retry {attempt}/{MAX_RETRIES} "
                f"in {wait_time}s"
            )

            time.sleep(wait_time)
            continue

        # Other 4xx responses normally cannot be fixed by retrying.
        return None, f"HTTP {response.status_code}"

    return (
        None,
        f"gave up after {MAX_RETRIES} retries "
        f"({last_error})"
    )


def extract_list(data, keys):
    """
    Extract a list of records from a ProofHub response.

    Returns None when the response structure is unexpected.
    """
    if isinstance(data, list):
        return data

    if isinstance(data, dict):
        for key in keys:
            if isinstance(data.get(key), list):
                return data[key]

    return None


def fetch_list(
    endpoint,
    keys,
    params=None,
    max_pages=1000
):
    """
    Fetch all pages from a ProofHub API endpoint.

    Some ProofHub endpoints ignore the page parameter and return the
    same records repeatedly. Duplicate IDs are therefore detected to
    prevent an endless loop.

    Returns:
        (items, error_message)
    """
    all_items = []
    seen = set()
    page = 1

    while page <= max_pages:
        request_params = {'page': page}

        if params:
            request_params.update(params)

        data, error = api_get(
            endpoint,
            request_params
        )

        if error:
            return (
                all_items,
                f"page {page}: {error}"
            )

        items = extract_list(data, keys)

        if items is None:
            if isinstance(data, dict):
                shape = list(data.keys())[:10]
            else:
                shape = type(data).__name__

            return (
                all_items,
                f"page {page}: unexpected response shape {shape}"
            )

        if not items:
            break

        new_items = []
        has_ids = False

        for item in items:
            if isinstance(item, dict):
                item_id = item.get('id')
            else:
                item_id = None

            if item_id is None:
                new_items.append(item)
                continue

            has_ids = True
            item_id_string = str(item_id)

            if item_id_string not in seen:
                seen.add(item_id_string)
                new_items.append(item)

        new_items_with_ids = any(
            isinstance(item, dict)
            and item.get('id') is not None
            for item in new_items
        )

        if has_ids and not new_items_with_ids:
            # This page repeated records that were already fetched.
            break

        all_items.extend(new_items)

        if not has_ids:
            # Duplicate pages cannot be detected without record IDs.
            break

        page += 1

    return all_items, None


def extract_id_from_field(field_value):
    """Extract an ID from a dictionary or dictionary-like string."""

    if field_value is None:
        return None

    try:
        if isinstance(field_value, dict):
            if field_value.get('id') is not None:
                return str(field_value['id'])

            return None

        if pd.isna(field_value):
            return None

        if (
            isinstance(field_value, str)
            and field_value.strip().startswith('{')
        ):
            field_dictionary = ast.literal_eval(
                field_value.strip()
            )

            if (
                isinstance(field_dictionary, dict)
                and field_dictionary.get('id') is not None
            ):
                return str(field_dictionary['id'])

    except Exception:
        pass

    return None


def fetch_reference(
    endpoint,
    keys,
    params=None,
    label=None
):
    """
    Fetch required reference data.

    The run stops if reference data cannot be fetched completely,
    because an incomplete output could overwrite the correct CSV.
    """
    label = label or endpoint

    items, error = fetch_list(
        endpoint,
        keys,
        params
    )

    if error:
        print(
            f"❌ Could not fetch {label}: {error}"
        )
        print(
            "   Stopping without overwriting the existing "
            "file in Drive."
        )
        sys.exit(1)

    print(f"   ✅ {label}: {len(items)}")

    return items


# ================= MAIN FUNCTION =================
def main():
    print("🚀 STARTING PROOFHUB AUTOMATION")
    print("=" * 70)

    if not API_KEY:
        print(
            "❌ PROOFHUB_API_KEY environment variable "
            "is not set"
        )
        sys.exit(1)

    failures = []

    # ---------- Reference data ----------
    print("📥 Downloading reference data...")

    people = fetch_reference(
        "people",
        ["people", "data", "items", "users"],
        label="people"
    )

    roles = fetch_reference(
        "roles",
        ["roles", "data", "items"],
        label="roles"
    )

    categories = fetch_reference(
        "categories",
        ["categories", "data", "items"],
        label="categories"
    )

    active_projects = fetch_reference(
        "projects",
        ["projects", "data", "items"],
        label="projects (active)"
    )

    archived_projects = fetch_reference(
        "projects",
        ["projects", "data", "items"],
        params={"archived": "true"},
        label="projects (archived)"
    )

    role_mapping = {
        str(role['id']): role.get('name', '')
        for role in roles
        if (
            isinstance(role, dict)
            and role.get('id') is not None
        )
    }

    category_mapping = {
        str(category['id']): category.get('name', '')
        for category in categories
        if (
            isinstance(category, dict)
            and category.get('id') is not None
        )
    }

    people_by_id = {}

    for person in people:
        if (
            not isinstance(person, dict)
            or person.get('id') is None
        ):
            continue

        full_name = (
            f"{str(person.get('first_name') or '').strip()} "
            f"{str(person.get('last_name') or '').strip()}"
        ).strip()

        role_id = extract_id_from_field(
            person.get('role')
        )

        people_by_id[str(person['id'])] = {
            'name': (
                full_name
                or person.get('name', '')
                or ''
            ),
            'role': (
                role_mapping.get(role_id, '')
                if role_id
                else ''
            ),
            'email': person.get('email', '') or ''
        }

    def get_employee_info(creator_id):
        person = people_by_id.get(
            str(creator_id)
        )

        if person:
            return (
                person['name'],
                person['role'],
                person['email']
            )

        return '', '', ''

    # ---------- Merge active and archived projects ----------
    projects = {}

    for project in active_projects + archived_projects:
        if (
            isinstance(project, dict)
            and project.get('id') is not None
            and str(project['id']) not in projects
        ):
            projects[str(project['id'])] = project

    print(
        f"   📦 Total unique projects: {len(projects)}"
    )

    # ---------- Client mapping sheet ----------
    print("\n🗂️  Syncing client mapping sheet...")

    try:
        client_mapping = sync_client_mapping(projects)

    except Exception as e:
        print(
            f"❌ Client mapping sheet failed: "
            f"{type(e).__name__}: {e}"
        )
        print(
            "   Stopping without overwriting the existing "
            "file in Drive."
        )
        sys.exit(1)

    project_info_dict = {}

    for project_id_string, project in projects.items():
        project_name = (
            project.get('title')
            or project.get('name')
            or f'Project_{project_id_string}'
        )

        category_id = extract_id_from_field(
            project.get('category')
        )

        project_info_dict[project_id_string] = {
            'name': project_name,
            'category_name': (
                category_mapping.get(category_id, '')
                if category_id
                else ''
            ),
            'start_date': str(
                project.get('start_date') or ''
            ).split('T')[0],
            'end_date': str(
                project.get('end_date') or ''
            ).split('T')[0],

            # IMPORTANT:
            # If the client is not mapped, keep it blank.
            # Do not use the ProofHub project name as Client Name.
            'client_name': client_mapping.get(
                project_id_string,
                ''
            )
        }

    # ---------- Time entries ----------
    print(
        "\n⏱️  Fetching timesheets and time entries..."
    )

    all_time_entries = []
    total_projects = len(projects)

    for index, (
        project_id_string,
        project
    ) in enumerate(projects.items(), start=1):

        project_id = project['id']
        details = project_info_dict[project_id_string]

        label = (
            f"  [{index}/{total_projects}] "
            f"project {project_id}"
        )

        timesheets, error = fetch_list(
            f"projects/{project_id}/timesheets",
            ["timesheets", "data", "items"]
        )

        if error:
            failures.append({
                'project_id': project_id,
                'stage': 'timesheets',
                'timesheet_id': '',
                'error': error
            })

            print(
                f"{label} ❌ timesheets failed: {error}"
            )
            continue

        project_entries = 0

        for timesheet in timesheets:
            if isinstance(timesheet, dict):
                timesheet_id = timesheet.get('id')
            else:
                timesheet_id = None

            if not timesheet_id:
                continue

            entries, error = fetch_list(
                (
                    f"projects/{project_id}/timesheets/"
                    f"{timesheet_id}/time"
                ),
                ["time_entries", "time", "data", "items"]
            )

            if error:
                failures.append({
                    'project_id': project_id,
                    'stage': 'time entries',
                    'timesheet_id': timesheet_id,
                    'error': error
                })

                print(
                    f"{label} ❌ timesheet {timesheet_id} "
                    f"entries failed "
                    f"(kept {len(entries)} fetched before "
                    f"the error): {error}"
                )

            for entry in entries:
                if not isinstance(entry, dict):
                    continue

                entry_date = str(
                    entry.get('date') or ''
                )

                if (
                    not entry_date
                    or entry_date < DATE_FROM
                ):
                    continue

                creator_id = None
                employee_name = ''
                employee_role = ''
                employee_email = ''

                if isinstance(
                    entry.get('creator'),
                    dict
                ):
                    creator_id = entry[
                        'creator'
                    ].get('id', '')

                    if creator_id:
                        (
                            employee_name,
                            employee_role,
                            employee_email
                        ) = get_employee_info(
                            creator_id
                        )

                entry['creator_id'] = creator_id
                entry['employee_name'] = employee_name
                entry['emp_role'] = employee_role
                entry['Email Address'] = employee_email

                entry['project_id'] = project_id
                entry['project_name'] = details['name']
                entry['client_name'] = details['client_name']
                entry['category_name'] = details[
                    'category_name'
                ]
                entry['project_start_date'] = details[
                    'start_date'
                ]
                entry['project_end_date'] = details[
                    'end_date'
                ]

                entry['timesheet_id'] = timesheet_id
                entry['timesheet_title'] = timesheet.get(
                    'title',
                    ''
                )

                all_time_entries.append(entry)
                project_entries += 1

        print(
            f"{label} → {len(timesheets)} timesheets, "
            f"{project_entries} entries since {DATE_FROM}"
        )

    # ================= PROCESS DATA =================
    if not all_time_entries:
        print("❌ No time entries found")
        return None, failures

    dataframe = pd.DataFrame(all_time_entries)

    if 'task' in dataframe.columns:

        def extract_task_details(task_object):
            if isinstance(task_object, dict):
                return {
                    'task_list_id': task_object.get(
                        'list_id',
                        ''
                    ),
                    'task_list_name': task_object.get(
                        'list_name',
                        ''
                    ),
                    'task_id': task_object.get(
                        'task_id',
                        ''
                    ),
                    'task_name': task_object.get(
                        'task_name',
                        ''
                    )
                }

            return {
                'task_list_id': '',
                'task_list_name': '',
                'task_id': '',
                'task_name': ''
            }

        task_details = dataframe['task'].apply(
            lambda value: pd.Series(
                extract_task_details(value)
            )
        )

        dataframe = pd.concat(
            [dataframe, task_details],
            axis=1
        )

    dataframe['logged_hours'] = pd.to_numeric(
        dataframe['logged_hours'],
        errors='coerce'
    ).fillna(0)

    dataframe['logged_mins'] = pd.to_numeric(
        dataframe['logged_mins'],
        errors='coerce'
    ).fillna(0)

    dataframe['total_mins'] = (
        dataframe['logged_hours'] * 60
    ) + dataframe['logged_mins']

    dataframe['total_hours'] = (
        dataframe['total_mins'] / 60.0
    ).round(2)

    date_columns = [
        'project_start_date',
        'project_end_date',
        'date'
    ]

    for column in date_columns:
        if column in dataframe.columns:
            dataframe[column] = (
                dataframe[column]
                .astype(str)
                .str.split('T')
                .str[0]
            )

            dataframe[column] = dataframe[
                column
            ].replace(
                [
                    'nan',
                    'None',
                    'NaT',
                    '<NA>'
                ],
                ''
            )

    if 'status' in dataframe.columns:
        dataframe['status'] = dataframe[
            'status'
        ].apply(
            lambda value: (
                'billable'
                if str(value).lower() == 'billed'
                else str(value)
            )
        )

    final_columns = [
        'creator_id',
        'employee_name',
        'Email Address',
        'emp_role',
        'date',
        'description',
        'logged_hours',
        'logged_mins',
        'total_mins',
        'total_hours',
        'project_id',
        'project_name',
        'client_name',
        'category_name',
        'project_start_date',
        'project_end_date',
        'status',
        'timesheet_id',
        'timesheet_title',
        'task_list_id',
        'task_list_name',
        'task_id',
        'task_name'
    ]

    existing_columns = [
        column
        for column in final_columns
        if column in dataframe.columns
    ]

    final_dataframe = dataframe[
        existing_columns
    ].copy()

    final_dataframe.to_csv(
        OUTPUT_FILENAME,
        index=False,
        encoding='utf-8'
    )

    print("\n✅ DATA PROCESSING COMPLETE!")
    print(
        f"📊 Time entries: "
        f"{len(final_dataframe)}"
    )
    print(
        f"📊 Projects with entries: "
        f"{final_dataframe['project_id'].nunique()}"
    )
    print(
        f"📊 Employees with entries: "
        f"{final_dataframe['creator_id'].nunique()}"
    )

    unmatched_creator_ids = final_dataframe.loc[
        final_dataframe[
            'employee_name'
        ].fillna('') == '',
        'creator_id'
    ].dropna().unique()

    if len(unmatched_creator_ids):
        print(
            f"⚠️  {len(unmatched_creator_ids)} creator IDs "
            f"not found in /people "
            f"(name/email blank): "
            f"{list(unmatched_creator_ids)}"
        )

    print(
        f"📁 Local file saved: {OUTPUT_FILENAME}"
    )

    return OUTPUT_FILENAME, failures


# ================= RUN SCRIPT =================
if __name__ == "__main__":
    csv_file, failures = main()
    exit_code = 0

    if csv_file:
        print(
            "\n📤 UPLOADING TO GOOGLE DRIVE..."
        )

        drive_folder_id = os.getenv(
            'GOOGLE_DRIVE_FOLDER_ID'
        )

        if drive_folder_id:
            upload_successful = upload_to_google_drive(
                csv_file,
                drive_folder_id
            )

            if upload_successful:
                print(
                    "✅ File successfully uploaded "
                    "to Google Drive!"
                )

            else:
                print(
                    "❌ Failed to upload to Google Drive"
                )
                exit_code = 1

        else:
            print(
                "⚠️  No Google Drive folder ID provided. "
                "File saved locally only."
            )

    else:
        print("❌ No CSV file to upload")
        exit_code = 1

    if failures:
        print("\n" + "=" * 70)
        print(
            f"❌ {len(failures)} FETCH FAILURE(S) — "
            f"data below is missing or partial in this run:"
        )
        print("=" * 70)

        for failure in failures:
            if failure['timesheet_id']:
                timesheet_text = (
                    f" timesheet "
                    f"{failure['timesheet_id']}"
                )
            else:
                timesheet_text = ''

            print(
                f"  • project {failure['project_id']} "
                f"[{failure['stage']}{timesheet_text}] "
                f"→ {failure['error']}"
            )

        exit_code = 1

    else:
        print(
            "\n✅ All projects and timesheets "
            "fetched with no failures."
        )

    sys.exit(exit_code)
