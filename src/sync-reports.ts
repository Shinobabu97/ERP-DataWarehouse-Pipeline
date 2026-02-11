/**
 * Weekly reporting pipeline:
 * - Starts CSV exports for one or more Xentral Analytics reports.
 * - Polls until each export is ready.
 * - Downloads the CSV.
 * - Creates / truncates / refills a corresponding Supabase Postgres table.
 *
 * This file is intentionally self‑contained and written in a straightforward,
 * "script style" so it is easy to read and debug from GitHub Actions logs.
 */
import { parse } from 'csv-parse/sync';
import pg from 'pg';

/**
 * Configuration is injected via environment variables.
 * These are usually wired from GitHub Actions secrets.
 */
const {
  // Base URL of the Xentral Analytics API, e.g. https://secret.xentral.biz/api/v1
  XENTRAL_BASE_URL,
  // Bearer token for authenticating against Xentral.
  XENTRAL_API_TOKEN,
  // Xentral Analytics collection ID whose reports should be synced.
  COLLECTION_ID,
  // Supabase transaction‑pooler connection string
  // (postgresql://...pooler.supabase.com:6543/postgres).
  SUPABASE_PG_CONNECTION_STRING
} = process.env;

// Basic configuration validation up front so failures are loud and clear.
if (!XENTRAL_BASE_URL || !XENTRAL_API_TOKEN || !COLLECTION_ID) {
  throw new Error('Missing Xentral configuration (XENTRAL_BASE_URL, XENTRAL_API_TOKEN, COLLECTION_ID).');
}

const parsedCollectionId = Number(COLLECTION_ID);
if (!Number.isFinite(parsedCollectionId)) {
  throw new Error(`Invalid COLLECTION_ID value: "${COLLECTION_ID}". Expected a numeric collection id.`);
}

if (!SUPABASE_PG_CONNECTION_STRING) {
  throw new Error('Missing Supabase Postgres connection string (SUPABASE_PG_CONNECTION_STRING).');
}

const { Client } = pg;

/**
 * Small helper to prefix log messages with an ISO timestamp.
 * This makes GitHub Actions logs much easier to scan.
 */
function log(message: string) {
  const now = new Date().toISOString();
  // eslint-disable-next-line no-console
  console.log(`[${now}] ${message}`);
}

/**
 * Converts a Xentral report title into a safe Postgres table name.
 *
 * We:
 * - trim whitespace
 * - remove null characters
 * - truncate to the Postgres identifier length limit (63 bytes)
 * - escape embedded quotes so it can be used inside a quoted identifier
 *
 * The returned string is intended to be used inside double quotes, e.g. `"${toTableName(title)}"`.
 */
function toTableName(title: string): string {
  const withoutNulls = title.replace(/\u0000/g, '').trim();
  let candidate = withoutNulls || 'xentral_report';

  // Postgres identifiers are limited to 63 bytes.
  // We truncate in a simple loop to avoid splitting multi‑byte characters mid‑sequence.
  // eslint-disable-next-line no-constant-condition
  while (Buffer.byteLength(candidate, 'utf8') > 63) {
    candidate = candidate.slice(0, -1);
  }

  // Escape double quotes so the value is safe inside a quoted identifier.
  return candidate.replace(/"/g, '""');
}

interface XentralReportSummary {
  id: number;
  title: string;
  collectionId: number | null;
}

/**
 * Fetches all Xentral Analytics reports and filters them by collection id.
 *
 * The Xentral endpoint returns a payload in the shape:
 * { data: [ { id, title, collectionId, ... }, ... ] }
 */
async function fetchReportsForCollection(collectionId: number): Promise<XentralReportSummary[]> {
  const url = `${XENTRAL_BASE_URL}/analytics/report`;
  const res = await fetch(url, {
    headers: {
      Authorization: `Bearer ${XENTRAL_API_TOKEN}`
    }
  });

  if (!res.ok) {
    const body = await res.text();
    throw new Error(
      `Failed to list Xentral reports for collection ${collectionId}: ${res.status} ${res.statusText} - ${body}`
    );
  }

  const raw = (await res.json()) as { data?: any[] } | any[];
  const outerArray = Array.isArray(raw) ? raw : raw?.data ?? [];
  const items = Array.isArray(outerArray) ? outerArray : [];

  const reports: XentralReportSummary[] = items
    .map((item) => {
      const id = Number(item?.id);
      const title = String(item?.title ?? '').trim();
      const itemCollectionId =
        item?.collectionId === null || item?.collectionId === undefined ? null : Number(item.collectionId);

      if (!Number.isFinite(id) || !title) {
        return null;
      }

      return {
        id,
        title,
        collectionId: Number.isFinite(itemCollectionId) ? (itemCollectionId as number) : null
      };
    })
    .filter((v): v is XentralReportSummary => v !== null);

  const filtered = reports.filter((r) => r.collectionId === collectionId);

  if (filtered.length === 0) {
    throw new Error(`No Xentral reports found for collectionId=${collectionId}.`);
  }

  return filtered;
}

/**
 * Starts a CSV export for a single Xentral Analytics report.
 *
 * Returns the Xentral export job ID which is later used to poll status.
 */
async function startExport(reportId: string): Promise<string> {
  const url = `${XENTRAL_BASE_URL}/analytics/report/${encodeURIComponent(reportId)}/export`;
  const res = await fetch(url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${XENTRAL_API_TOKEN}`
    },
    body: JSON.stringify({
      settings: {
        exportFormat: 'csv'
      }
    })
  });

  if (!res.ok) {
    const body = await res.text();
    throw new Error(`Failed to start export for report ${reportId}: ${res.status} ${res.statusText} - ${body}`);
  }

  const raw = (await res.json()) as unknown;
  // Xentral currently returns: [ { data: [ { id, status, ... } ] } ]
  // We keep the parsing defensive so that if the shape changes, we can
  // log the full body and adjust this in one place.
  const outer = Array.isArray(raw) ? raw[0] : (raw as any);
  const first = outer?.data?.[0] as { id?: string } | undefined;
  const exportId = first?.id;

  if (!exportId) {
    // Log the unexpected structure to help debugging
    // eslint-disable-next-line no-console
    console.error('Unexpected Xentral export response shape:', JSON.stringify(raw, null, 2));
    throw new Error(`No export id returned for report ${reportId}`);
  }

  return exportId;
}

/**
 * Polls Xentral for an existing export job until it is finished.
 *
 * Returns the signed CSV download URL once the export is `success`.
 * Throws if the job reports `error` or does not finish within a timeout.
 */
async function waitForExport(reportId: string, exportId: string): Promise<string> {
  const maxAttempts = 180; // 3 minutes at 1s intervals
  const delayMs = 1_000;

  const url = `${XENTRAL_BASE_URL}/analytics/report/${encodeURIComponent(
    reportId
  )}/export/${encodeURIComponent(exportId)}`;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    const res = await fetch(url, {
      headers: {
        Authorization: `Bearer ${XENTRAL_API_TOKEN}`
      }
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(
        `Failed to poll export ${exportId} for report ${reportId}: ${res.status} ${res.statusText} - ${body}`
      );
    }

    const raw = (await res.json()) as unknown;
    // Assume same shape as startExport: [ { data: [ { status, url, ... } ] } ]
    const outer = Array.isArray(raw) ? raw[0] : (raw as any);
    const first = outer?.data?.[0] as { status?: string; url?: string } | undefined;
    const status = first?.status;
    const downloadUrl = first?.url;

    if (status === 'success') {
      if (!downloadUrl) {
        throw new Error(`Export for report ${reportId} succeeded but no URL was returned.`);
      }
      return downloadUrl;
    }

    if (status === 'error') {
      throw new Error(`Export for report ${reportId} failed: ${JSON.stringify(raw)}`);
    }

    log(`Report ${reportId} export ${exportId} status=${status ?? 'unknown'} (attempt ${attempt})`);
    await new Promise((resolve) => setTimeout(resolve, delayMs));
  }

  throw new Error(`Export for report ${reportId} did not complete within timeout.`);
}

/**
 * Downloads the finished CSV file into memory.
 * One report is processed at a time so this is safe even for large CSVs.
 */
async function downloadCsv(downloadUrl: string): Promise<Buffer> {
  const res = await fetch(downloadUrl);
  if (!res.ok) {
    const body = await res.text();
    throw new Error(`Failed to download CSV: ${res.status} ${res.statusText} - ${body}`);
  }
  const arrayBuffer = await res.arrayBuffer();
  return Buffer.from(arrayBuffer);
}

/**
 * Converts an arbitrary CSV header into a safe SQL identifier.
 *
 * Rules:
 * - lower‑case everything
 * - replace any non [a‑z0‑9] with underscores
 * - collapse multiple underscores into a single one
 * - trim leading / trailing underscores
 */
function sanitizeColumnName(raw: string): string {
  const lower = raw.toLowerCase().trim();
  const replaced = lower.replace(/[^a-z0-9]+/g, '_');
  const collapsed = replaced.replace(/_+/g, '_');
  const trimmed = collapsed.replace(/^_+/, '').replace(/_+$/, '');
  return trimmed || 'col';
}

/**
 * Reads only the header row of a CSV buffer and returns
 * an array of sanitised column names to be used in SQL.
 */
function parseCsvHeader(csvBuffer: Buffer): string[] {
  const text = csvBuffer.toString('utf8');
  const firstLine = text.split(/\r?\n/, 1)[0] ?? '';
  const headers = parse(firstLine, {
    delimiter: ',',
    relaxColumnCount: true
  })[0] as string[];
  return headers.map(sanitizeColumnName);
}

/**
 * Ensures that the destination table schema matches the current CSV headers.
 *
 * Behaviour:
 * - If the table does not exist, it is created with all columns as `text`.
 * - If the table exists:
 *   - New CSV columns are added as `text`.
 *   - Columns that no longer exist in the CSV are dropped.
 *   - Existing columns keep their current data types (manual changes are preserved).
 */
async function syncTableSchema(client: pg.Client, tableName: string, columns: string[]): Promise<void> {
  const columnDefs = columns.map((col, index) => {
    const safeName = col || `col_${index + 1}`;
    return `"${safeName}" text`;
  });

  // Check whether the table already exists in the current schema.
  const existsResult = await client.query<{
    exists: boolean;
  }>(
    `
      SELECT EXISTS (
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = current_schema()
          AND table_name = $1
      ) AS exists;
    `,
    [tableName]
  );

  const tableExists = existsResult.rows[0]?.exists === true;

  if (!tableExists) {
    const createSql = `
      CREATE TABLE "${tableName}" (
        ${columnDefs.join(',\n        ')}
      );
    `;

    await client.query(createSql);
    return;
  }

  // Fetch existing columns for the table in the current schema.
  const existingColumnsResult = await client.query<{
    column_name: string;
  }>(
    `
      SELECT column_name
      FROM information_schema.columns
      WHERE table_schema = current_schema()
        AND table_name = $1;
    `,
    [tableName]
  );

  const existingColumns = existingColumnsResult.rows.map((r) => r.column_name);
  const existingSet = new Set(existingColumns);
  const desiredSet = new Set(columns);

  // Add any new columns as text.
  for (let index = 0; index < columns.length; index++) {
    const col = columns[index] || `col_${index + 1}`;
    if (!existingSet.has(col)) {
      const addSql = `ALTER TABLE "${tableName}" ADD COLUMN "${col}" text;`;
      await client.query(addSql);
    }
  }

  // Drop columns that are no longer present in the CSV.
  for (const existing of existingColumns) {
    if (!desiredSet.has(existing)) {
      const dropSql = `ALTER TABLE "${tableName}" DROP COLUMN "${existing}";`;
      await client.query(dropSql);
    }
  }
}

/**
 * Deletes all existing rows so that each run represents
 * a full snapshot replacement of the report.
 */
async function truncateTable(client: pg.Client, tableName: string): Promise<void> {
  await client.query(`TRUNCATE TABLE "${tableName}";`);
}

/**
 * Inserts all CSV rows into the destination table.
 *
 * Implementation details:
 * - Parses the full CSV into an array of records.
 * - Computes the original header names and their sanitised SQL column
 *   names once.
 * - Inserts rows in batches of 1000 using parameterised INSERT statements.
 *
 * If CSVs grow much larger in the future this can be swapped for a
 * streaming COPY‑based importer, but this approach keeps the code simple
 * and is fast enough for ~100k rows per report on a weekly schedule.
 */
async function copyCsvIntoTable(client: pg.Client, tableName: string, csvBuffer: Buffer): Promise<void> {
  const text = csvBuffer.toString('utf8');
  const records = parse(text, {
    columns: true,
    skip_empty_lines: true
  }) as Record<string, string>[];

  if (records.length === 0) {
    return;
  }

  // Compute original header names and their sanitized SQL column names once.
  const originalColumns = Object.keys(records[0]);
  const columns = originalColumns.map(sanitizeColumnName);

  const batchSize = 1000;

  for (let i = 0; i < records.length; i += batchSize) {
    const batch = records.slice(i, i + batchSize);

    const values: unknown[] = [];
    const valuePlaceholders: string[] = [];

    batch.forEach((row, rowIndex) => {
      // Keep column ordering stable to match INSERT column list.
      const rowValues = originalColumns.map((key) => (row as Record<string, unknown>)[key] ?? null);
      const offset = rowIndex * originalColumns.length;
      const placeholders = rowValues.map((_, colIndex) => `$${offset + colIndex + 1}`);
      values.push(...rowValues);
      valuePlaceholders.push(`(${placeholders.join(', ')})`);
    });

    const columnList = columns.map((c) => `"${c}"`).join(', ');
    const insertSql = `INSERT INTO "${tableName}" (${columnList}) VALUES ${valuePlaceholders.join(', ')};`;
    await client.query(insertSql, values);
  }
}

/**
 * Full end‑to‑end pipeline for a single report:
 * 1. Start export in Xentral and obtain export ID.
 * 2. Poll Xentral until the export is finished and get the CSV URL.
 * 3. Download the CSV.
 * 4. Connect to Supabase Postgres.
 * 5. Ensure the destination table schema matches the CSV headers.
 * 6. Truncate the table.
 * 7. Insert all rows from the CSV in batches.
 */
async function processReport(reportId: string, title: string): Promise<void> {
  log(`Starting sync for report ${reportId} (${title})`);
  const exportId = await startExport(reportId);
  log(`Started export for report ${reportId} with exportId=${exportId}`);

  const downloadUrl = await waitForExport(reportId, exportId);
  log(`Export for report ${reportId} is ready at URL=${downloadUrl}`);

  const csvBuffer = await downloadCsv(downloadUrl);
  log(`Downloaded CSV for report ${reportId}, size=${csvBuffer.byteLength} bytes`);

  const headers = parseCsvHeader(csvBuffer);
  const tableName = toTableName(title);

  const client = new Client({
    connectionString: SUPABASE_PG_CONNECTION_STRING
  });
  await client.connect();

  try {
    await syncTableSchema(client, tableName, headers);
    await truncateTable(client, tableName);
    await copyCsvIntoTable(client, tableName, csvBuffer);
    log(`Finished loading data into table "${title}" for report ${reportId}`);
  } finally {
    await client.end();
  }
}

/**
 * Entry point: discovers all reports for the configured collection
 * and runs the pipeline sequentially for each.
 */
async function main() {
  const reports = await fetchReportsForCollection(parsedCollectionId);

  for (const report of reports) {
    const reportId = String(report.id);
    const title = report.title;

    try {
      await processReport(reportId, title);
    } catch (err) {
      log(`Error processing report ${reportId} (${title}): ${(err as Error).message}`);
      throw err;
    }
  }

  log('All reports processed successfully.');
}

// eslint-disable-next-line @typescript-eslint/no-floating-promises
main().catch((err) => {
  // eslint-disable-next-line no-console
  console.error(err);
  process.exit(1);
});

