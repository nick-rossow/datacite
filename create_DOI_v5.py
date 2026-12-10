 
# =============================================================================
# Script: create_DOI_v4.py
# Changed format for input file to match Twishi's spreadsheet.
# Purpose:
#   Automate DOI creation or update via the DataCite REST API from a spreadsheet,
#   and WRITE BACK the resulting DOI to the input file (Excel/CSV) per row.
# Usage:
#   python create_DOI_v4.py <input_file> --auth <repo_id:password> \
#     --publication-year <year> --related-item-title <title> \
#     --related-item-pub-year <year> --related-item-identifier <url> [options]
# Required Arguments:
#   file                         Path to the input .xlsx or .csv file (write-back will update this file)
#   --auth                       Repository credentials in format: REPO_ID:REPO_PASSWORD
#   --publication-year           Publication year to use for all DOIs
#   --related-item-title         Title for the related item (eg RAiD title)
#   --related-item-pub-year      Publication year for the related item (eg RAiD year)
#   --related-item-identifier    Identifier URL for the related item (eg RAiD URL)
#
# Optional Arguments:
#   --api-url                    DataCite API endpoint (default: https://api.test.datacite.org/dois)
#                                Use production: https://api.datacite.org/dois
#   --dry-run                    Simulate run (no API calls, no write-back)
#   --prefix                     Repository prefix (required when DOI is blank to auto-generate suffix)
#   --append-suffix-to-url       Append "?wdt_column_filter[5]=" + DOI suffix to the landing page URL.
#                                If DOI is provided, append pre-publish; if minted, PATCH after creation.
#   --event                      DOI state: 'draft', 'publish', or 'register' (default: draft)
#   --preflight                  Run a SAFE authentication check (GET /clients/<REPO_ID>)
#   --user-agent                 Override the default User-Agent
#   --no-backup                  Do not create a timestamped backup before writing back
# Notes:
#   - Test first in https://api.test.datacite.org/dois with TEST credentials/prefix.
#   - Production DOIs are permanent (cannot be deleted, only updated).
#   - Change append_suffix_to_url logic as needed for your use case.
#   - Change User-Agent to a monitored mailbox for your org.
# =============================================================================

import pandas as pd
import requests
import json
import logging
import argparse
import os
import re
import shutil
from datetime import datetime
from typing import Optional, Tuple

# Logging
LOG_FILE = "doi_publish.log"
logging.basicConfig(
    filename=LOG_FILE,
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

# Spreadsheet column names expected
REQUIRED_FIELDS = ["project title", "first name", "last name"]
CREATOR = "Phenomics Australia"
CREATOR_ROR = "https://ror.org/0201hm243"
PUBLISHER = "Phenomics Australia"
base_url = "https://phenomicsaustralia.org.au/project"

# Fixed text to place before DOI suffix when appending to the URL
URL_SUFFIX_PREFIX = "?wdt_column_filter[5]="

# Allowed DOI state transitions
VALID_EVENTS = {"draft", "publish", "register"}

# Default User-Agent (can be overridden via env var DATACITE_USER_AGENT or --user-agent)
DEFAULT_USER_AGENT = os.environ.get("DATACITE_USER_AGENT", "create_DOI_v4/1.0 (mailto:nick.rossow@anu.edu.au)")


def build_creators(metadata) -> list[dict]:
    """Build DataCite creators from optional Funder spreadsheet columns."""
    creator_keys = []
    for key in metadata:
        if not isinstance(key, str):
            continue
        match = re.fullmatch(r"funder (\d+)", key)
        if match:
            creator_keys.append((int(match.group(1) or 0), key))

    creators = []
    for _, key in sorted(creator_keys):
        name = metadata.get(key)
        if name is None or pd.isna(name) or not str(name).strip():
            continue

        creator = {
            "name": str(name).strip(),
            "nameType": "Organizational",
        }
        number = re.fullmatch(r"funder (\d+)", key).group(1)
        ror_key = f"funder {number} ror"
        ror = metadata.get(ror_key)
        if ror is None or pd.isna(ror) or not str(ror).strip():
            ror = metadata.get(f"funder_{number}_ror")

        if ror is not None and not pd.isna(ror) and str(ror).strip():
            ror_value = str(ror).strip()
            if not ror_value.startswith("https://"):
                ror_value = f"https://ror.org/{ror_value}"
            creator["affiliation"] = [{
                "affiliationIdentifier": ror_value,
                "affiliationIdentifierScheme": "ROR",
            }]

        creators.append(creator)

    if creators:
        return creators

    return [{
        "name": CREATOR,
        "nameType": "Organizational",
        "affiliation": [{
            "affiliationIdentifier": CREATOR_ROR,
            "affiliationIdentifierScheme": "ROR",
        }],
    }]


def validate_metadata(metadata):
    """Validate required fields."""
    missing_fields = [field for field in REQUIRED_FIELDS if not metadata.get(field)]
    if missing_fields:
        return False, f"Missing required fields: {', '.join(missing_fields)}"
    return True, None


def normalize_dataframe_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Convert all column names to lowercase for case-insensitive access."""
    df.columns = df.columns.str.lower()
    return df


def extract_doi_suffix(doi: Optional[str]) -> Optional[str]:
    """Return DOI suffix (content after first '/')."""
    if not doi or "/" not in doi:
        return None
    return doi.split("/", 1)[1]


def build_full_suffix(suffix: str) -> str:
    """Always prepend the fixed text before the DOI suffix."""
    return f"{URL_SUFFIX_PREFIX}{suffix}"


def append_suffix_to_url(base_url: str, full_suffix: str) -> str:
    """
    Append full_suffix to base URL.
    If base_url already has a query string, convert leading '?' to '&'.
    """
    if not base_url or not full_suffix:
        return base_url
    if "?" in base_url:
        return base_url + full_suffix.replace("?", "&", 1)
    return base_url + full_suffix


def preflight_auth_check(api_url: str, username: str, password: str, user_agent: Optional[str] = None) -> bool:
    """
    SAFE preflight: authenticate without creating a DOI.
    Calls GET /clients/<REPO_ID> (Member API) with Basic Auth.
    """
    base = api_url.rstrip("/")
    if base.endswith("/dois"):
        base = base[:-5]  # remove '/dois'
    repo_id = username
    url = f"{base}/clients/{repo_id}"
    print(f"[Preflight] GET {url}")
    headers = {"User-Agent": user_agent or DEFAULT_USER_AGENT, "Accept": "application/vnd.api+json"}
    resp = requests.get(url, auth=(username, password), headers=headers)
    print(f"[Preflight] Status: {resp.status_code}")
    print(f"[Preflight] Body (first 200 chars): {resp.text[:200]}")
    return resp.status_code == 200


def publish_doi(
    metadata,
    dry_run: bool,
    api_url: str,
    username: str,
    password: str,
    append_suffix_flag: bool,
    prefix: Optional[str],
    event: str,
    publication_year: int,
    user_agent: Optional[str] = None,
    related_item_title: Optional[str] = None,
    related_item_pub_year: Optional[str] = None,
    related_item_identifier: Optional[str] = None,
) -> Tuple[Optional[bool], Optional[str]]:
    """
    Publish/transition DOI or simulate in dry-run, with optional URL suffix appending.

    Returns: (result_flag, resulting_doi)
      - result_flag: True (success), False (failure), None (skipped)
      - resulting_doi: The DOI string that applies to this row after the operation
                       (existing DOI or newly minted), or None if unavailable.
    """
    # Validate required metadata
    is_valid, error_msg = validate_metadata(metadata)
    if not is_valid:
        msg = f"Skipping row due to validation error: {error_msg}. Row data: {metadata}"
        print(msg)
        logging.error(msg)
        return None, None

    # DOI field handling (omit if blank/NaN)
    doi_value = metadata.get("doi")
    if pd.isna(doi_value) or str(doi_value).strip() == "":
        doi_value = None
    else:
        doi_value = str(doi_value).strip()

    url_for_payload = base_url

    # If DOI provided and we want to append suffix, do it pre-publish
    if append_suffix_flag and doi_value:
        raw_suffix = extract_doi_suffix(doi_value)
        if raw_suffix:
            full_suffix = build_full_suffix(raw_suffix)
            url_for_payload = append_suffix_to_url(base_url, full_suffix)
            print(f"Appended full suffix '{full_suffix}' to URL: '{base_url}' -> '{url_for_payload}'")

    # Build minimal valid DataCite attributes
    attributes = {
        "event": event,  # use CLI-provided event (default: draft)
        "titles": [{"title": metadata.get("project title")}],
        "creators": build_creators(metadata),
        "publisher": {
            "name": PUBLISHER,
            "schemeUri": "https://ror.org",
            "publisherIdentifier": CREATOR_ROR,
            "publisherIdentifierScheme": "ROR",
            "lang": "en"
        },
        "publicationYear": publication_year,
        "relatedItems": [{
            "titles": [
                {"title": related_item_title}
            ],
            "relationType": "IsPartOf",
            "publicationYear": related_item_pub_year,
            "relatedItemType": "Award",
            "relatedItemIdentifier": {
                "relatedItemIdentifier": related_item_identifier,
                "relatedItemIdentifierType": "URL"
            }
        }],
        "types": {"resourceTypeGeneral": "Award"},
        "url": url_for_payload,
    }

    contributors = []

    # ---- Personal Researcher contributor (existing behaviour) ----
    first_name = str(metadata.get("first name", "")).strip() if metadata.get("first name") is not None else ""
    last_name = str(metadata.get("last name", "")).strip() if metadata.get("last name") is not None else ""

    contrib_name = f"{last_name}, {first_name}".strip()
    if contrib_name.strip(", "):
        researcher = {
            "nameType": "Personal",
            "contributorType": "Researcher",
            "name": contrib_name,
        }

        orcid = metadata.get("orcid")
        if orcid and pd.notna(orcid) and str(orcid).strip():
            orcid_value = str(orcid).strip()
            if not orcid_value.startswith("https://"):
                orcid_value = f"https://orcid.org/{orcid_value}"
            researcher["nameIdentifiers"] = [
                {
                    "nameIdentifier": orcid_value,
                    "nameIdentifierScheme": "ORCID",
                    "schemeURI": "https://orcid.org",
                }
            ]

        contributors.append(researcher)


    # ---------------- Producers (NEW MULTI SUPPORT) ----------------
    for i in [1, 2]:
        producer_key = f"producer {i}"
        ror_key = f"producer {i} ror"

        producer = metadata.get(producer_key)
        if producer and pd.notna(producer) and str(producer).strip():
            prod = {
                "nameType": "Organizational",
                "contributorType": "Producer",
                "name": str(producer).strip(),
            }

            producer_ror = metadata.get(ror_key)
            if producer_ror and pd.notna(producer_ror) and str(producer_ror).strip():
                ror_val = str(producer_ror).strip()
                if not ror_val.startswith("https://"):
                    ror_val = f"https://ror.org/{ror_val}"
                prod["nameIdentifiers"] = [{
                    "nameIdentifier": ror_val,
                    "nameIdentifierScheme": "ROR",
                    "schemeURI": "https://ror.org"}]

            contributors.append(prod)


    # Attach contributors if any exist
    if contributors:
        attributes["contributors"] = contributors
        
        # If no DOI provided, include prefix so API can auto-generate suffix
        if doi_value:
            attributes["doi"] = doi_value
        else:
            if not prefix:
                msg = (
                    "Skipping row: DOI is empty but no --prefix provided. "
                    "Add --prefix <your-prefix> (e.g., 10.5072) to mint DOIs without specifying a suffix."
                )
                print(msg)
                logging.error(msg)
                return None, None
            attributes["prefix"] = prefix

        payload = {"data": {"type": "dois", "attributes": attributes}}

        # Debug: Show payload
        print(f"Prepared payload for '{metadata.get('project title')}':\n{json.dumps(payload, indent=2)}")

        if dry_run:
            msg = f"[DRY RUN] Would send DOI request for: {metadata.get('project title')} (event='{event}')"
            print(msg)
            logging.info(msg)
            # In dry-run, return the existing DOI if present; else None
            return True, doi_value

        print(f"Sending request for: {metadata.get('project title')}...")
        headers = {"Content-Type": "application/vnd.api+json", "User-Agent": user_agent or DEFAULT_USER_AGENT}
        response = requests.post(api_url, headers=headers, auth=(username, password), data=json.dumps(payload))
        print(f"Response Status: {response.status_code}")
        print(f"Response Body: {response.text}")

        if response.status_code == 201:
            # Success — work out the DOI we should write back
            resp_json = {}
            try:
                resp_json = response.json()
            except Exception:
                pass
            minted_doi = (
                (resp_json.get("data", {}) or {}).get("id")
                or (resp_json.get("data", {}) or {}).get("attributes", {}).get("doi")
                or doi_value
            )
            msg = f"DOI request successful for: {metadata.get('project title')} (event='{event}'). DOI: {minted_doi}"
            print(msg)
            logging.info(msg)

            # If suffix appending requested but DOI was minted now, PATCH the URL with full suffix
            if append_suffix_flag and not doi_value and minted_doi:
                try:
                    raw_suffix = extract_doi_suffix(minted_doi)
                    if raw_suffix:
                        full_suffix = build_full_suffix(raw_suffix)
                        updated_url = append_suffix_to_url(base_url, full_suffix)
                        print(f"Minted DOI: {minted_doi}. Appending full suffix '{full_suffix}' to URL and PATCHing...")
                        patch_payload = {"data": {"id": minted_doi, "type": "dois", "attributes": {"url": updated_url}}}
                        base = api_url.rstrip("/")
                        patch_url = f"{base}/{minted_doi}"
                        patch_headers = {"Content-Type": "application/vnd.api+json", "User-Agent": user_agent or DEFAULT_USER_AGENT}
                        patch_resp = requests.patch(patch_url, headers=patch_headers, auth=(username, password), data=json.dumps(patch_payload))
                        print(f"PATCH Status: {patch_resp.status_code}")
                        print(f"PATCH Body: {patch_resp.text}")
                        if patch_resp.status_code in (200, 201):
                            logging.info(f"Updated URL for DOI {minted_doi} to {updated_url}")
                        else:
                            logging.error(f"Failed to update URL for DOI {minted_doi}: {patch_resp.status_code} {patch_resp.text}")
                except Exception as e:
                    print(f"Error handling minted DOI URL update: {e}")
                    logging.error(f"Error handling minted DOI URL update: {e}")
            return True, minted_doi

        else:
            msg = f"Failed DOI request for {metadata.get('project title')} (event='{event}'). Status: {response.status_code}, Error: {response.text}"
            print(msg)
            logging.error(msg)
            return False, None


def _make_backup_if_needed(path: str, no_backup: bool) -> Optional[str]:
    if no_backup:
        return None
    if not os.path.exists(path):
        return None
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    base, ext = os.path.splitext(path)
    backup_path = f"{base}.backup-{ts}{ext}"
    shutil.copy2(path, backup_path)
    print(f"Backup created: {backup_path}")
    return backup_path


def _write_back(file_path: str, df: pd.DataFrame, no_backup: bool = False):
    """Write the updated DataFrame back to the same file (creates a backup unless --no-backup)."""
    _make_backup_if_needed(file_path, no_backup)
    if file_path.endswith(".xlsx"):
        # Ensure we use openpyxl engine as per environment expectations
        df.to_excel(file_path, index=False, engine="openpyxl")
        print(f"Updated Excel written to: {file_path}")
    elif file_path.endswith(".csv"):
        df.to_csv(file_path, index=False)
        print(f"Updated CSV written to: {file_path}")
    else:
        # Fallback, try Excel
        df.to_excel(file_path, index=False, engine="openpyxl")
        print(f"Updated file written (as Excel) to: {file_path}")


def main():
    parser = argparse.ArgumentParser(description="Publish DOIs from a spreadsheet using DataCite API and write back resulting DOIs.")
    parser.add_argument("file", help="Path to the input file (.xlsx or .csv)")
    parser.add_argument("--dry-run", action="store_true", help="Enable dry-run mode (no API calls, no write-back)")
    parser.add_argument("--api-url", default="https://api.test.datacite.org/dois", help="DataCite API endpoint")
    parser.add_argument("--auth", required=True, help="Authentication in format repo_id:password")
    parser.add_argument("--prefix", help="Repository prefix (required when DOI is blank to auto-generate suffix)")
    parser.add_argument("--append-suffix-to-url", action="store_true",
                        help="Append '?wdt_column_filter[5]=' + DOI suffix to the landing page URL.")
    parser.add_argument("--event", default="draft",
                        help="DOI event/state to apply: 'draft', 'publish', or 'register' (default: draft)")
    parser.add_argument("--preflight", action="store_true",
                        help="Run a SAFE preflight (GET /clients/<REPO_ID>) that does not create a DOI.")
    parser.add_argument("--user-agent", help="User-Agent header value (overrides DATACITE_USER_AGENT env var)")
    parser.add_argument("--no-backup", action="store_true", help="Do not create a timestamped backup before write-back")
    parser.add_argument("--publication-year", type=int, required=True, help="Publication year to use for all DOIs")
    parser.add_argument("--related-item-title", required=True, help="Title for the related item")
    parser.add_argument("--related-item-pub-year", required=True, help="Publication year for the related item")
    parser.add_argument("--related-item-identifier", required=True, help="Identifier URL for the related item")
    args = parser.parse_args()

    # Validate event value
    event = args.event.strip().lower()
    if event not in VALID_EVENTS:
        print(f"Error: --event must be one of {sorted(VALID_EVENTS)} (got '{args.event}')")
        return

    # Parse auth
    if ":" not in args.auth:
        print("Error: --auth must be in format repo_id:password")
        return
    username, password = args.auth.split(":", 1)

    # File exists?
    if not os.path.exists(args.file):
        print(f"Error: File '{args.file}' not found.")
        return

    # SAFE preflight (only when explicitly requested; never creates a DOI)
    if args.preflight and not args.dry_run:
        ok = preflight_auth_check(args.api_url, username, password, args.user_agent)
        if not ok:
            print("Preflight failed: check repository credentials and endpoint (test vs production).")
            print("Test: https://api.test.datacite.org/dois  Production: https://api.datacite.org/dois")
            return

    
    # Read input
    if args.file.endswith(".xlsx"):
        sheet_name = "Successful"  # default sheet name (case-insensitive)
        try:
            df = pd.read_excel(args.file, sheet_name=sheet_name)
        except ValueError:
            print(f"Error: Excel file does not contain a sheet named '{sheet_name}'.")
            print("Please create the sheet and try again.")
            return
    elif args.file.endswith(".csv"):
        df = pd.read_csv(args.file)
    else:
        print("Error: Unsupported file type. Use .xlsx or .csv.")
        return

    
    # Normalize column names to lowercase for case-insensitive access
    df = normalize_dataframe_columns(df)

    # Ensure a 'doi' column exists for write-back
    if 'doi' not in df.columns:
        df['doi'] = None

    #Ensure DOI column is string-compatible (prevents dtype warning/error)
    df['doi'] = df['doi'].astype('string')

    success_count, fail_count, skip_count = 0, 0, 0

    # Iterate and collect results to write back
    for idx, row in df.iterrows():
        row_dict = row.to_dict()
        result_flag, resulting_doi = publish_doi(
            row_dict,
            args.dry_run,
            args.api_url,
            username,
            password,
            args.append_suffix_to_url,
            args.prefix,
            event,
            args.publication_year,
            args.user_agent,
            args.related_item_title,
            args.related_item_pub_year,
            args.related_item_identifier,
        )

        if result_flag is True:
            success_count += 1
            if resulting_doi:
                full_doi_url = f"https://doi.org/{resulting_doi}"
                df.at[idx, 'doi'] = full_doi_url
        elif result_flag is False:
            fail_count += 1
        else:
            skip_count += 1

    print("\n=== Summary ===")
    print(f"Total rows: {len(df)}")
    print(f"Successful: {success_count}")
    print(f"Failed: {fail_count}")
    print(f"Skipped: {skip_count}")

    # Write back unless dry-run
    if not args.dry_run:
        _write_back(args.file, df, no_backup=args.no_backup)
    else:
        print("Dry-run enabled: no write-back performed.")


if __name__ == "__main__":
    main()
