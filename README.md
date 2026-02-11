# Xentral → Supabase Reporting Pipeline

This repository contains a small, focused pipeline that

- exports CSV reports from **Xentral Analytics**,
- loads them into **Supabase Postgres** into per‑report tables, and
- runs automatically every week via **GitHub Actions**.

The design goal is **simple, predictable, and easy to debug** – no hidden magic.

---

## High‑level architecture

- **Trigger**: GitHub Actions workflow (`.github/workflows/xentral-reports.yml`)
  - Runs on a weekly cron (Monday 02:00 UTC) and can also be run manually.
- **Worker**: TypeScript script (`src/sync-reports.ts`)
  - Discovers all Xentral Analytics reports for a configured collection.
  - For each report:
    - Calls the Xentral Analytics API to start a CSV export.
    - Polls Xentral until the export is finished.
    - Downloads the CSV.
    - Connects directly to Supabase Postgres using a **transaction pooler** connection string.
    - Ensures the destination table schema matches the CSV headers.
    - Truncates the table and inserts all rows from the CSV in batches.

Visually:

```mermaid
flowchart TD
  cron[GitHubActions_cron] --> job[SyncReportsJob]
  job --> script[TypeScript_sync-reports]
  script --> xentral[XentralAnalyticsAPI]
  script --> db[SupabasePostgres]
```

---

## Data model

For each Xentral report in the configured collection, the script uses the report **title**
as the basis for the Supabase table name. The title is converted into a safe Postgres
identifier (trimmed, truncated to the identifier length limit, with quotes escaped) and used
as a quoted identifier in SQL.

### What happens on each run

For each report:

1. **Start export** at Xentral
   - `POST /analytics/report/{reportId}/export` with body:

     ```json
     { "settings": { "exportFormat": "csv" } }
     ```

   - Xentral responds with a structure like:

     ```json
     [
       {
         "data": [
           { "id": "export-id-uuid", "status": "pending", ... }
         ]
       }
     ]
     ```

2. **Poll export status** at Xentral
   - `GET /analytics/report/{reportId}/export/{id}` once per second.
   - Stops when `status === "success"` and uses the returned `url` to download the CSV.

3. **Download CSV**
   - CSV is downloaded into memory as a `Buffer` (one report at a time).

4. **Ensure table exists**
   - The CSV header row is parsed and sanitized into safe SQL identifiers (lowercased, spaces and special characters replaced with `_`).
   - A `CREATE TABLE IF NOT EXISTS` is executed:

     ```sql
     CREATE TABLE IF NOT EXISTS "xentral_report_{reportId}" (
       "col_1" text,
       "col_2" text,
       ...
     );
     ```

     If the table already exists, this is a no‑op and **the schema is not dropped**.

5. **Replace data**
   - `TRUNCATE TABLE "xentral_report_{reportId}";`
   - CSV rows are inserted in **batches of 1000 rows**.
   - All columns are stored as `text`. You can later create views or derived tables with stricter types if needed.

On every weekly run the data is therefore **fully refreshed** for each table while the schema remains stable.

---

## Configuration and secrets

The script is driven entirely by environment variables. In GitHub Actions they are supplied through **Secrets**.

### Required variables

In your GitHub repository, under  
`Settings → Secrets and variables → Actions`, define:

- `XENTRAL_BASE_URL`  
  Example: `https://secret.xentral.biz/api/v1`

- `XENTRAL_API_TOKEN`  
  Xentral bearer token **without** the word `Bearer`.

- `COLLECTION_ID`  
  Numeric Xentral Analytics **collection id**. All reports whose `collectionId` matches this value
  are synced.

- `SUPABASE_PG_CONNECTION_STRING`  
  The **transaction pooler** connection string from Supabase, e.g.

  ```text
  postgresql://postgres.xxxxx:[YOUR_DB_PASSWORD]@aws-1-eu-central-1.pooler.supabase.com:6543/postgres
  ```

  Copy this from the Supabase dashboard:

  - `Settings → Database → Connection pooling`
  - Type: **Node.js**
  - Method: **Transaction pooler**

> Note: underscores and other special characters in the password are fine.  
> If you see `password authentication failed for user "postgres"`, verify you replaced `[YOUR-PASSWORD]` with the **actual** database password and that there are no extra quotes or spaces.

### Optional local `.env` for testing

For local runs you can create a `.env` file in the repo root (not committed) with the same keys:

```bash
XENTRAL_BASE_URL=https://secret.xentral.biz/api/v1
XENTRAL_API_TOKEN=your-xentral-token
COLLECTION_ID=912
SUPABASE_PG_CONNECTION_STRING=postgresql://...
```

Then run:

```bash
npm install
npx tsx src/sync-reports.ts
```

---

## Code walkthrough

All pipeline logic lives in `src/sync-reports.ts`.

Key functions:

- `fetchReportsForCollection(collectionId)`  
  Lists all Xentral Analytics reports and filters them by `collectionId`, returning `(id, title)` pairs
  used to drive the pipeline.

- `toTableName(title)`  
  Converts a Xentral report title into a safe Postgres table name, suitable for use as a quoted
  identifier while keeping the visible name as close as possible to the original title.

- `startExport(reportId)`  
  Starts a CSV export at Xentral and returns the export job ID.

- `waitForExport(reportId, exportId)`  
  Polls Xentral once per second until the export becomes `success` and returns the CSV download URL.

- `downloadCsv(url)`  
  Downloads the CSV into a Node.js `Buffer`.

- `sanitizeColumnName(raw)`  
  Transforms a raw CSV header into a safe SQL identifier:
  - lowercases,
  - replaces non‑alphanumeric characters with `_`,
  - collapses multiple `_`,
  - trims leading/trailing `_`.

- `parseCsvHeader(csvBuffer)`  
  Reads the first line of the CSV and returns an array of sanitized column names. Used when generating
  the initial `CREATE TABLE` statement and schema synchronisation.

- `syncTableSchema(client, tableName, columns)`  
  Ensures that the destination table schema matches the current CSV headers:
  - creates the table with `text` columns if it does not exist,
  - adds new CSV columns as `text`,
  - drops columns that no longer appear in the CSV,
  - keeps existing column data types unchanged (so manual edits in Supabase persist).

- `truncateTable(client, tableName)`  
  Truncates the table before loading new data.

- `copyCsvIntoTable(client, tableName, csvBuffer)`  
  Parses the full CSV with `csv-parse`, then:

  - Computes original header names and their sanitized SQL column names once.
  - Inserts rows in batches of 1000 using parametrized `INSERT` statements.

- `processReport(reportId, title)`  
  Orchestrates the full flow for a single report:

  1. Start export + get export ID.
  2. Poll until status `success` and read download URL.
  3. Download CSV.
  4. Connect to Supabase Postgres using `pg.Client`.
  5. Synchronise the table schema with the CSV headers.
  6. Truncate and batch‑insert rows.

- `main()`  
  Discovers all reports for `COLLECTION_ID` and processes each one sequentially.

Logging is timestamped and designed to make GitHub Actions logs easy to read:

- Start/end per report,
- Export status polling,
- CSV download size,
- Completion per table,
- Any caught errors.

---

## GitHub Actions workflow

The workflow file is `.github/workflows/xentral-reports.yml`.

- Triggers:
  - `schedule: "0 2 * * 1"` → every Monday at 02:00 UTC.
  - `workflow_dispatch` → manual trigger from the Actions tab.
- Steps:
  1. Check out the repository.
  2. Set up Node.js 20.
  3. `npm install`
  4. `npm run sync` with all necessary environment variables wired from Secrets.

You do **not** need to configure anything special in the Actions UI – the presence of the workflow file is enough.

---

## Behaviour on schema changes

- The script keeps the **set of columns** in Supabase aligned with the current Xentral CSV headers:
  - New CSV columns are added as `text`.
  - Columns that disappear from the CSV are dropped from the table.
- Existing columns keep their current data types, so manual adjustments made directly in Supabase
  are **not overwritten** by the pipeline.

---

## Extending the pipeline

- **Sync a different set of reports**: change `COLLECTION_ID` (GitHub secret) to point to another
  Xentral Analytics collection. On the next run, all reports in that collection will be discovered
  and synced.

- **Change schedule**: edit `cron` in `.github/workflows/xentral-reports.yml`.

---

## Troubleshooting

- **`No export id returned for report {id}`**
  - The response shape from Xentral changed or the report ID is invalid.
  - Check the Actions logs for the printed `Unexpected Xentral export response shape` JSON.

- **`Export for report {id} did not complete within timeout`**
  - The export stayed in `pending` for longer than 3 minutes.
  - Rerun or investigate the report in Xentral.

- **`password authentication failed for user "postgres"`**
  - The `SUPABASE_PG_CONNECTION_STRING` secret is wrong.
  - Make sure you replaced `[YOUR-PASSWORD]` with the actual password and copied the full transaction pooler URL.

- **`connect ENETUNREACH ...:5432`**
  - Using the **direct** DB host instead of the **pooler**.
  - Switch to the transaction pooler connection string.

If you run into anything subtle, the script is intentionally small and readable – open `src/sync-reports.ts` and the logs together and you should be able to see exactly what is happening.

