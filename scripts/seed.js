import fs from 'fs';
import zlib from 'zlib';
import csv from 'csv-parser';
import { pools, getFragmentNodeId } from '../config/db.js';

const filePath = process.argv[2];
const MAX_ROWS = Number(process.argv[3] || 50000);

if (!filePath || !fs.existsSync(filePath)) {
  console.error('Usage: node scripts/seed.js <path-to-services.csv(.gz)> [maxRows]');
  process.exit(1);
}

const BATCH_SIZE = 1000;
let batch1 = [];
let batch2 = [];
let batch3 = [];
let totalProcessed = 0;

async function flushBatch(nodeId, rows) {
  if (rows.length === 0) return;
  const sql = `
    INSERT IGNORE INTO train_stops
    (stop_id, service_date, service_type, station_name, arrival_delay, version)
    VALUES ?
  `;
  await pools[nodeId].query(sql, [rows]);
}

async function flushAll() {
  await Promise.all([
    flushBatch(1, batch1),
    flushBatch(2, batch2),
    flushBatch(3, batch3)
  ]);
  batch1 = [];
  batch2 = [];
  batch3 = [];
}

console.log(`Seeding up to ${MAX_ROWS} rows from ${filePath}...`);

const rawStream = fs.createReadStream(filePath);
const inputStream = filePath.endsWith('.gz') ? rawStream.pipe(zlib.createGunzip()) : rawStream;
const parser = inputStream.pipe(csv());

for await (const row of parser) {
  if (totalProcessed >= MAX_ROWS) {
    parser.destroy();
    break;
  }

  const stopId = Number(row['Stop:RDT-ID'] || row['RDT-ID'] || totalProcessed + 1);
  const serviceDate = (row['Service:Date'] || '2025-03-01').slice(0, 10);
  const serviceType = (row['Service:Type'] || 'Unknown').trim();
  const stationName = (row['Stop:Station name'] || row['Station name'] || 'Unknown').trim();
  const arrivalDelay = parseInt(row['Stop:Arrival delay'] || '0', 10) || 0;

  const record = [stopId, serviceDate, serviceType, stationName, arrivalDelay, 1];
  const targetShard = getFragmentNodeId(serviceType);

  batch1.push(record);
  if (targetShard === 2) batch2.push(record);
  else batch3.push(record);

  totalProcessed++;

  if (batch1.length >= BATCH_SIZE) {
    await flushAll();
    process.stdout.write(`\rInserted ${totalProcessed} rows...`);
  }
}

await flushAll();
console.log(`\nSeeding complete! Total rows processed: ${totalProcessed}`);
process.exit(0);
