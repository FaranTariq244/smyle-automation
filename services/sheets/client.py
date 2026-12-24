"""
Google Sheets client using service account OAuth flow.
Handles authentication and worksheet access.
"""
import os
import json
import random
import time
import gspread
from gspread.exceptions import APIError
from gspread.http_client import HTTPClient
from google.oauth2.service_account import Credentials
from config_store import get_setting

SCOPES = [
    "https://spreadsheets.google.com/feeds",
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive"
]


class RetryingHTTPClient(HTTPClient):
    """
    gspread HTTP client that retries rate-limit (429), timeout (408) and
    5xx errors with backoff, then gives up and raises.

    The Sheets quota is per minute ("Write requests per minute per user"),
    so the waits add up to a bit over a minute — enough for the window to
    reset. gspread's own BackOffHTTPClient is not used because it never
    stops retrying once its wait reaches the 128s cap.

    Usage: gspread.authorize(creds, http_client=RetryingHTTPClient)
    """

    RETRY_CODES = (408, 429, 500, 502, 503, 504)
    WAITS = (5, 10, 20, 30, 60)  # seconds before each retry

    def request(self, *args, **kwargs):
        for attempt, wait in enumerate(self.WAITS + (None,), start=1):
            try:
                return super().request(*args, **kwargs)
            except APIError as e:
                if e.code not in self.RETRY_CODES or wait is None:
                    raise
                retry_after = e.response.headers.get("Retry-After", "")
                if retry_after.isdigit():
                    wait = max(wait, int(retry_after))
                wait += random.uniform(0, 2)
                print(f"  [SHEETS] API {e.code} - retry {attempt}/{len(self.WAITS)} in {wait:.0f}s")
                time.sleep(wait)


def get_credentials():
    """
    Get Google service account credentials.

    Tries to load credentials from:
    1. GOOGLE_SHEETS_CREDENTIALS environment variable (raw JSON string)
    2. auth.json file in project root

    Returns:
        Credentials: Google service account credentials with required scopes
    """
    env_json = os.getenv("GOOGLE_SHEETS_CREDENTIALS")
    if env_json:
        info = json.loads(env_json)
        return Credentials.from_service_account_info(info, scopes=SCOPES)
    return Credentials.from_service_account_file("auth.json", scopes=SCOPES)


def get_worksheet():
    """
    Get the Google Sheets worksheet to work with.

    Uses locally stored settings (config.db):
    - SPREAD_SHEET_NAME: Name of the spreadsheet
    - WORK_SHEET_NAME: Name of the worksheet within the spreadsheet

    Returns:
        gspread.Worksheet: The worksheet object to read/write data

    Raises:
        AssertionError: If SPREAD_SHEET_NAME or WORK_SHEET_NAME are not set
    """
    creds = get_credentials()
    gc = gspread.authorize(creds)
    ss_name = get_setting("SPREAD_SHEET_NAME")
    ws_name = get_setting("WORK_SHEET_NAME")
    assert ss_name and ws_name, "Missing SPREAD_SHEET_NAME or WORK_SHEET_NAME."
    ss = gc.open(ss_name)
    return ss.worksheet(ws_name)
