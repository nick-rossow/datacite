# create_DOI_v4.py

## Overview
`create_DOI_v4.py` automates **DOI creation or update** via the [DataCite REST API](https://support.datacite.org/docs/api) using data from a spreadsheet.

---

## Purpose
- Create or update DOIs from `.xlsx` or `.csv` files.
- Integrate with DataCite API for DOI management.

---
## Spreadsheet Columns
```
first name | last name | orcid | project title | producer 1 | producer 1 ror | producer 2 | producer 2 ror | url | doi (optional)
```
- If DOI is blank, `--prefix` is required.
- `publication_year` must be an integer.

---
## Changes required
  - Change append_suffix_to_url line 65 logic as needed for your use case. This is what sets the URL of the DOI 
  - Change User-Agent - line 71 - to your contact email.
  - Change ROR for publisher on line 179 - 185

---
## Usage
```bash
python create_DOI_v4.py <input_file> --auth <repo_id:password> [options]
```
## How I used it
``` bash
python3 create_DOI_v4.py metadata.xlsx --auth APN.REPO:<redacted> --api-url https://api.test.datacite.org/dois --prefix 10.83986 --event draft --append-suffix-to-url --publication-year 2026 --related-item-title "Pipeline Accelerator - Voucher Scheme - 25-26 Round 1" --related-item-pub-year "2026" --related-item-identifier "https://raid.org/10.82287/f7b08ebc" 
```
---

## Required Arguments
- **`file`**  
  Path to the input `.xlsx` or `.csv` file.

- **`--auth`**  
  Repository credentials in format:  
  ```
  REPO_ID:REPO_PASSWORD
  ```

---

## Options
| Option | Description |
|--------|-------------|
| `--api-url` | DataCite API endpoint (default: `https://api.test.datacite.org/dois`). Use production: `https://api.datacite.org/dois`. |
| `--dry-run` | Simulate run (no API calls). |
| `--prefix` | Repository prefix (required when DOI is blank to auto-generate suffix). |
| `--append-suffix-to-url` | Append `"?wdt_column_filter[5]=" + DOI suffix` to the landing page URL. If DOI is provided, append pre-publish; if minted, PATCH after creation. |
| `--event` | DOI state: `draft`, `publish`, or `register` (default: `draft`). |
| `--publication-year` | Year the voucher was awarded|
| `--related-item-title` | the name of the voucher round (RAiD title) |
| `--related-item-pub-year` | year of the voucher round |
| `--related-item-identifier` | full RAiD URL |

---

## Spreadsheet Columns
```
project title | first name | last name | funder 1 | funder 1 ror | funder 2 | funder 2 ror | doi (optional)
```
- `Funder 1` and `Funder 1 ROR` define the first organizational creator.
- Additional creators can be added with numbered columns such as `Funder 2` and `Funder 2 ROR`.
- ROR values may be full URLs or IDs; IDs are converted to `https://ror.org/<id>`.
- The spreadsheet values are sent to DataCite in the `creators` field.
- When no funder columns contain a value, the existing Phenomics Australia creator is used.
- If DOI is blank, `--prefix` is required.

---
## Notes
- Test in `https://api.test.datacite.org/dois` with **TEST credentials/prefix** first.
- **Production DOIs are permanent.**


