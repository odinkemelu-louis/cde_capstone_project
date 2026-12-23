import psycopg2
import pandas as pd
import os
from dotenv import load_dotenv
import argparse
import re
from pathlib import Path
import boto3
import json
from google.oauth2 import service_account
from googleapiclient.discovery import build


# 1. DEFINE PROJECT DIRECTORIES


BASE_DIR = Path(__file__).resolve().parent

CONFIG_DIR = BASE_DIR.parent / "config"



# 2. CREATE CONFIGURATION LOADER


def load_config(filename):

    file_path = CONFIG_DIR / filename

    # Check whether file exists
    if not file_path.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {file_path}"
        )

    # Read JSON configuration
    with open(file_path, "r", encoding="utf-8") as file:
        config = json.load(file)

    return config



# 3. LOAD CONFIGURATION FILES


database_config = load_config("database_config.json")

#aws_config = load_config("aws_config.json")

# Google credentials are loaded by the Google authentication library.
google_credentials_path = CONFIG_DIR / "credentials.json"



# 4. VALIDATE GOOGLE CREDENTIALS FILE


if not google_credentials_path.exists():
    raise FileNotFoundError(
        f"Google credentials file not found: {google_credentials_path}"
    )


print("Configuration files loaded successfully!")


def extraction_postgres(database_config): #extraction of dataset from the postgresql database
    conn = psycopg2.connect(
        dbname=database_config["database_name"],
        user=database_config["username"],
        password=database_config["password"],
        host=database_config["hostname"],
        port=5432,
        sslmode="require",
    )
    cur = conn.cursor()
    output_dir = BASE_DIR / "superbase"
    output_dir.mkdir(parents=True, exist_ok=True)
    cur.execute("SELECT * FROM cde_capstone_project.orders")
    orders = cur.fetchall()
    columns = [desc[0] for desc in cur.description]
    #print(orders)
    orders_df = pd.DataFrame(orders, columns=columns)
    orders_df.to_csv(output_dir / "orders.csv", index=False)


    ## superbase data extraction

    #users table extraction
    cur.execute("select * from cde_capstone_project.users")
    users = cur.fetchall()
    columns = [desc[0] for desc in cur.description]
    #print(users)

    # to pandas dataframe
    users_df = pd.DataFrame(users, columns=columns)
    users_df.to_csv(output_dir / "users.csv", index=False)

    cur.execute("select * from cde_capstone_project.restaurants")
    restaurants = cur.fetchall()
    columns = [desc[0] for desc in cur.description]
    #print(restaurants)

    # to pandas dataframe
    restaurants_df = pd.DataFrame(restaurants, columns=columns)
    restaurants_df.to_csv(output_dir / "restaurants.csv", index=False)

    # order items table extraction
    cur.execute('select * from cde_capstone_project.order_items')
    order_items = cur.fetchall()
    columns = [desc[0] for desc in cur.description]
    #print(order_items)

    orders_df = pd.DataFrame(order_items, columns=columns)
    orders_df.to_csv(output_dir / "order_items.csv", index=False)


    # payments table extraction
    cur.execute('select * from cde_capstone_project.payments')
    payment = cur.fetchall()
    columns = [desc[0] for desc in cur.description]
    #print(columns)
    #print(payment)

    # to pandas dataframe
    payments_df = pd.DataFrame(payment, columns=columns)
    payments_df.to_csv(output_dir / "payment.csv", index=False)

    # couriers table extraction
    cur.execute('select * from cde_capstone_project.couriers')
    couriers = cur.fetchall()
    columns = [desc[0] for desc in cur.description]

    #print(couriers)


    # to pandas dataframe
    couriers_df = pd.DataFrame(couriers, columns=columns)
    couriers_df.to_csv(output_dir / "courier.csv", index=False)
    conn.close()

    return



SCRIPT_DIR = Path(__file__).resolve().parent
BUCKET_NAME = "cde-capstone-project"
AWS_REGION = "eu-central-1"
DEFAULT_OUTPUT_DIR = SCRIPT_DIR / "s3_downloads"
WINDOWS_RESERVED_NAMES = {
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{number}" for number in range(1, 10)),
    *(f"LPT{number}" for number in range(1, 10)),
}


def create_s3_client():
    load_dotenv(CONFIG_DIR / ".env")
    access_key = os.getenv("AWS-ACCESS-KEY")
    secret_key = os.getenv("AWS-SECRET-KEY")

    if bool(access_key) != bool(secret_key):
        raise ValueError(
            "Set both AWS-ACCESS-KEY and AWS-SECRET-KEY in python/.env, "
            "or configure the standard AWS credential provider."
        )

    client_options = {"region_name": AWS_REGION}
    if access_key and secret_key:
        client_options["aws_access_key_id"] = access_key
        client_options["aws_secret_access_key"] = secret_key

    return boto3.client("s3", **client_options)


def local_path_for_key(output_dir, key):
    parts = []
    for part in key.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            raise ValueError(f"Refusing unsafe S3 object key: {key!r}")

        safe_part = re.sub(r'[<>:"\\|?*]', "_", part).rstrip(" .")
        if not safe_part:
            safe_part = "_"
        if safe_part.split(".", 1)[0].upper() in WINDOWS_RESERVED_NAMES:
            safe_part = f"_{safe_part}"
        parts.append(safe_part)

    if not parts:
        raise ValueError(f"Cannot use S3 object key as a local file path: {key!r}")

    root = output_dir.resolve()
    destination = root.joinpath(*parts)
    if not destination.resolve().is_relative_to(root):
        raise ValueError(f"Refusing unsafe S3 object key: {key!r}")
    return destination


def download_objects(s3_client, prefix, output_dir):
    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=BUCKET_NAME, Prefix=prefix)
    output_dir.mkdir(parents=True, exist_ok=True)

    downloaded = 0
    for page in pages:
        for item in page.get("Contents", []):
            key = item["Key"]
            if key.endswith("/"):
                continue

            destination = local_path_for_key(output_dir, key)
            destination.parent.mkdir(parents=True, exist_ok=True)
            s3_client.download_file(BUCKET_NAME, key, str(destination))
            downloaded += 1
            print(f"Downloaded {key} -> {destination}")

    return downloaded


def main():
    parser = argparse.ArgumentParser(
        description=f"Download objects from the S3 bucket {BUCKET_NAME}."
    )
    parser.add_argument(
        "--prefix",
        default="",
        help="Optional S3 key prefix to limit the download (for example, data/2026/).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Local destination folder (default: {DEFAULT_OUTPUT_DIR}).",
    )
    args = parser.parse_args()

    count = download_objects(create_s3_client(), args.prefix, args.output_dir)
    if count:
        print(f"Download complete: {count} object(s) saved in {args.output_dir.resolve()}")
    else:
        print(f"No objects found in s3://{BUCKET_NAME}/{args.prefix}")


def run_s3_extraction():
    download_objects(create_s3_client(), prefix="", output_dir=DEFAULT_OUTPUT_DIR)


# google drive dataset extraction

SCRIPT_DIR = Path(__file__).resolve().parent
CREDENTIALS_FILE = google_credentials_path
DEFAULT_FOLDER_ID = "1-VuHw3Rl40UIm98bS988SdUOSpELzisW"
SCOPES = [
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/spreadsheets.readonly",
]
SPREADSHEET_MIME_TYPE = "application/vnd.google-apps.spreadsheet"


def list_folder_files(drive_service, folder_id):
    files = []
    page_token = None

    while True:
        response = drive_service.files().list(
            q=f"'{folder_id}' in parents and trashed=false",
            pageSize=1000,
            pageToken=page_token,
            fields="nextPageToken, files(id, name, mimeType)",
        ).execute()
        files.extend(response.get("files", []))
        page_token = response.get("nextPageToken")
        if not page_token:
            return files


def extract_spreadsheets(drive_service, sheets_service, folder_id, output_dir):
    output_dir.mkdir(parents=True, exist_ok=True)
    dataframes = {}

    for file in list_folder_files(drive_service, folder_id):
        if file["mimeType"] != SPREADSHEET_MIME_TYPE:
            continue

        spreadsheet_id = file["id"]
        file_name = file["name"]
        metadata = sheets_service.spreadsheets().get(
            spreadsheetId=spreadsheet_id
        ).execute()
        sheets = metadata.get("sheets", [])
        if not sheets:
            print(f"Skipping spreadsheet with no worksheets: {file_name}")
            continue

        sheet_name = sheets[0]["properties"]["title"]
        escaped_sheet_name = sheet_name.replace("'", "''")
        result = sheets_service.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id,
            range=f"'{escaped_sheet_name}'",
        ).execute()
        values = result.get("values", [])
        if not values:
            print(f"Skipping empty worksheet: {file_name}")
            continue

        dataframe = pd.DataFrame(values[1:], columns=values[0])
        safe_name = re.sub(r'[<>:"/\\|?*]', "_", file_name).strip(" .")
        csv_path = output_dir / f"{safe_name}_{spreadsheet_id}.csv"
        dataframe.to_csv(csv_path, index=False)
        dataframes[file_name] = dataframe
        print(f"Extracted {file_name} ({dataframe.shape[0]} rows) to {csv_path}")

    return dataframes


def main_google_sheet():
    if not CREDENTIALS_FILE.is_file():
        raise FileNotFoundError(
            f"Google service-account credentials not found: {CREDENTIALS_FILE}"
        )

    credentials = service_account.Credentials.from_service_account_file(
        str(CREDENTIALS_FILE),
        scopes=SCOPES,
    )
    drive_service = build("drive", "v3", credentials=credentials)
    sheets_service = build("sheets", "v4", credentials=credentials)

    folder_id = os.environ.get("GOOGLE_DRIVE_FOLDER_ID", DEFAULT_FOLDER_ID)
    output_dir = SCRIPT_DIR / "extracted_data"
    dataframes = extract_spreadsheets(
        drive_service,
        sheets_service,
        folder_id,
        output_dir,
    )
    print(f"Extraction completed: {len(dataframes)} spreadsheet(s) saved.")
    return dataframes


def run_google_sheet_extraction():
    main_google_sheet()


def run_postgres_extraction():
    extraction_postgres(load_config("database_config.json"))




if __name__ == "__main__":
    main()
    main_google_sheet()
    extraction_postgres(database_config)

