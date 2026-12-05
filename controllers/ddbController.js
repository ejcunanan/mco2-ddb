import { pools, CURRENT_NODE_ID } from '../config/db.js';

const TABLE_NAME = 'train_stops';
const PK_COL = 'stop_id';

const VALID_ISOLATION_LEVELS = new Set([
  'READ UNCOMMITTED',
  'READ COMMITTED',
  'REPEATABLE READ',
  'SERIALIZABLE',
]);

function sanitizeIsolation(raw) {
  const upper = (raw || 'REPEATABLE READ').toUpperCase();
  return VALID_ISOLATION_LEVELS.has(upper) ? upper : 'REPEATABLE READ';
}

function getFragmentNode(record) {
  if (!record || !record.service_type) return 2;
  return String(record.service_type).trim() === 'Intercity' ? 2 : 3;
}

function sleep(ms) {
  const safeMs = Math.min(Math.max(Number(ms) || 0, 0), 15000);
  return safeMs > 0 ? new Promise((resolve) => setTimeout(resolve, safeMs)) : Promise.resolve();
}

async function queueReplication(targetNodeId, operation, payload, sourceNodeId = CURRENT_NODE_ID) {
  const preferredHost = Number(targetNodeId) === 1 ? Number(sourceNodeId) : 1;
  const candidates = Array.from(new Set([preferredHost, Number(sourceNodeId), 1, 2, 3])).filter(
    (id) => id !== Number(targetNodeId)
  );

  const stopIdVal = Number(payload?.stop_id ?? 0);

  for (const hostId of candidates) {
    try {
      await pools[hostId].query(
        `INSERT INTO replication_queue (target_node, operation, stop_id, payload, status)
         VALUES (?, ?, ?, ?, 'PENDING')`,
        [targetNodeId, operation, stopIdVal, JSON.stringify(payload)]
      );
      return hostId;
    } catch (err) {
      console.error(`[Queue Error on Node ${hostId}]:`, err.message);
    }
  }
  return null;
}

async function runReadTransaction({ txId, nodeId, itemId, isolationLevel, useSharedLock = true }) {
  const pool = pools[nodeId];
  const startTime = Date.now();
  let conn;

  try {
    conn = await pool.getConnection();
    await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
    await conn.beginTransaction();

    const lockClause = useSharedLock ? ' LOCK IN SHARE MODE' : '';
    const sql = `SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1${lockClause}`;
    const [rows] = await conn.query(sql, [itemId]);

    await sleep(150);

    await conn.commit();
    const endTime = Date.now();
    const row = rows[0] || null;

    return {
      txId,
      nodeId,
      status: 'COMMITTED',
      isolationLevel,
      lockType: useSharedLock ? 'SHARED (S-LOCK)' : 'MVCC SNAPSHOT',
      actionDetail: row
        ? `Read delay = ${row.arrival_delay}m (v${row.version}) at ${row.station_name}`
        : `Read 0 rows (Stop #${itemId} not found)`,
      sql,
      startOffsetMs: startTime,
      endOffsetMs: endTime,
      durationMs: endTime - startTime,
      rowCount: rows.length,
      data: row,
    };
  } catch (err) {
    if (conn) {
      try { await conn.rollback(); } catch (_) {}
    }
    const endTime = Date.now();
    return {
      txId,
      nodeId,
      status: 'ABORTED',
      isolationLevel,
      error: err.message,
      startOffsetMs: startTime,
      endOffsetMs: endTime,
      durationMs: endTime - startTime,
      rowCount: 0,
      data: null,
    };
  } finally {
    if (conn) conn.release();
  }
}

// ============================================================================
// 1. CLUSTER STATUS (Exact row counts + per-node & cluster pending queue)
// ============================================================================
export async function getClusterStatus(req, res) {
  const nodeIds = [1, 2, 3];
  const nodes = {};
  let totalPendingQueue = 0;

  await Promise.all(
    nodeIds.map(async (id) => {
      try {
        const [countRows] = await pools[id].query(
          `SELECT COUNT(*) AS exact_rows FROM ${TABLE_NAME}`
        );
        const [qRows] = await pools[id].query(
          `SELECT COUNT(*) AS cnt FROM replication_queue WHERE status = 'PENDING'`
        );
        const pendingCount = Number(qRows[0]?.cnt ?? 0);
        totalPendingQueue += pendingCount;

        nodes[id] = {
          nodeId: id,
          online: true,
          rowCount: Number(countRows[0]?.exact_rows ?? 0),
          pendingQueue: pendingCount,
        };
      } catch (err) {
        nodes[id] = {
          nodeId: id,
          online: false,
          rowCount: 0,
          pendingQueue: 0,
          error: err.message,
        };
      }
    })
  );

  return res.json({
    success: true,
    currentNode: Number(CURRENT_NODE_ID),
    localPendingQueue: totalPendingQueue,
    nodes,
  });
}

// ============================================================================
// 2. SELECT STOPS (With automatic failover across nodes 1 -> 2 -> 3)
// ============================================================================
export async function readStops(req, res) {
  const isolationLevel = sanitizeIsolation(req.query.isolation);
  const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 25, 1), 500);
  const stopId = (req.query.stop_id || '').trim();
  const station = (req.query.station || '').trim();
  const serviceType = (req.query.service_type || '').trim();

  let primaryNode = Number(CURRENT_NODE_ID) || 1;
  if (serviceType === 'Intercity') {
    primaryNode = 2;
  } else if (serviceType && serviceType !== 'Intercity') {
    primaryNode = 3;
  }

  const fallbackOrder = Array.from(new Set([primaryNode, 1, 2, 3]));
  let sourceNode = primaryNode;
  let conn = null;

  for (const candidate of fallbackOrder) {
    try {
      conn = await pools[candidate].getConnection();
      sourceNode = candidate;
      break;
    } catch (_) {
      // Try next surviving node
    }
  }

  if (!conn) {
    return res.status(503).json({ success: false, error: 'All database nodes are unreachable.' });
  }

  try {
    await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
    await conn.beginTransaction();

    const conditions = [];
    const params = [];

    if (stopId && !Number.isNaN(Number(stopId))) {
      conditions.push(`${PK_COL} = ?`);
      params.push(Number(stopId));
    }
    if (station) {
      conditions.push(`station_name LIKE ?`);
      params.push(`%${station}%`);
    }
    if (serviceType) {
      conditions.push(`service_type = ?`);
      params.push(serviceType);
    }

    const whereClause = conditions.length ? `WHERE ${conditions.join(' AND ')}` : '';
    const sql = `SELECT * FROM ${TABLE_NAME} ${whereClause} ORDER BY ${PK_COL} DESC LIMIT ?`;
    params.push(limit);

    const [rows] = await conn.query(sql, params);
    await conn.commit();

    return res.json({
      success: true,
      sourceNode,
      isolationLevel,
      count: rows.length,
      rows,
    });
  } catch (err) {
    if (conn) {
      try { await conn.rollback(); } catch (_) {}
    }
    return res.status(500).json({ success: false, error: err.message });
  } finally {
    if (conn) conn.release();
  }
}

// ============================================================================
// 3. DISTRIBUTED INSERT / UPDATE / DELETE (Parallel Writes + Queue Fallback)
// ============================================================================
export async function createStop(req, res) {
  const { stop_id, service_date, service_type, station_name, arrival_delay, isolation, delayMs } = req.body;
  const isolationLevel = sanitizeIsolation(isolation);
  const cleanDate = String(service_date || '').slice(0, 10);
  const record = {
    stop_id: Number(stop_id),
    service_date: cleanDate,
    service_type,
    station_name,
    arrival_delay: Number(arrival_delay ?? 0),
    version: 1,
  };

  const fragmentNode = getFragmentNode(record);
  const targets = [1, fragmentNode];

  const sql = `INSERT INTO ${TABLE_NAME} (stop_id, service_date, service_type, station_name, arrival_delay, version)
               VALUES (?, ?, ?, ?, ?, ?)`;
  const values = [record.stop_id, record.service_date, record.service_type, record.station_name, record.arrival_delay, record.version];

  const results = {};
  await Promise.all(
    targets.map(async (nodeId) => {
      let conn;
      try {
        conn = await pools[nodeId].getConnection();
        await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await conn.beginTransaction();
        await conn.query(sql, values);
        await sleep(delayMs);
        await conn.commit();
        results[nodeId] = { status: 'COMMITTED' };
      } catch (err) {
        if (conn) {
          try { await conn.rollback(); } catch (_) {}
        }
        const queuedOn = await queueReplication(nodeId, 'INSERT', record, fragmentNode);
        results[nodeId] = { status: 'QUEUED', queuedOn, error: err.message };
      } finally {
        if (conn) conn.release();
      }
    })
  );

  return res.json({
    success: true,
    operation: 'INSERT',
    stop_id: record.stop_id,
    isolationLevel,
    delayMs: Number(delayMs || 0),
    targets,
    results,
  });
}

export async function updateStop(req, res) {
  const id = Number(req.params.id || req.body.stop_id);
  const { service_date, service_type, station_name, arrival_delay, isolation, delayMs } = req.body;
  const isolationLevel = sanitizeIsolation(isolation);
  const cleanDate = String(service_date || '').slice(0, 10);

  if (!id) {
    return res.status(400).json({ success: false, error: 'Missing stop_id.' });
  }

  let oldShard = null;
  for (const lookupNode of [1, 2, 3]) {
    try {
      const [existing] = await pools[lookupNode].query(
        `SELECT service_type FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`,
        [id]
      );
      if (existing.length) {
        oldShard = getFragmentNode(existing[0]);
        break;
      }
    } catch (_) {}
  }

  const newShard = getFragmentNode({ service_type });
  const targets = Array.from(new Set([1, newShard]));
  const results = {};

  if (oldShard && oldShard !== newShard) {
    try {
      await pools[oldShard].query(`DELETE FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`, [id]);
      results[`oldShard_${oldShard}`] = { status: 'MIGRATED_DELETE' };
    } catch (err) {
      const queuedOn = await queueReplication(oldShard, 'DELETE', { stop_id: id }, newShard);
      results[`oldShard_${oldShard}`] = { status: 'QUEUED_DELETE', queuedOn, error: err.message };
    }
  }

  const sql = `UPDATE ${TABLE_NAME}
               SET service_date = ?, service_type = ?, station_name = ?, arrival_delay = ?, version = version + 1
               WHERE ${PK_COL} = ?`;
  const values = [cleanDate, service_type, station_name, Number(arrival_delay ?? 0), id];

  await Promise.all(
    targets.map(async (nodeId) => {
      let conn;
      try {
        conn = await pools[nodeId].getConnection();
        await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await conn.beginTransaction();

        const [locked] = await conn.query(`SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? FOR UPDATE`, [id]);
        if (locked.length === 0 && nodeId === newShard && oldShard && oldShard !== newShard) {
          await conn.query(
            `INSERT INTO ${TABLE_NAME} (stop_id, service_date, service_type, station_name, arrival_delay, version)
             VALUES (?, ?, ?, ?, ?, 1)`,
            [id, cleanDate, service_type, station_name, Number(arrival_delay ?? 0)]
          );
        } else {
          await conn.query(sql, values);
        }

        await sleep(delayMs);
        await conn.commit();
        results[nodeId] = { status: 'COMMITTED' };
      } catch (err) {
        if (conn) {
          try { await conn.rollback(); } catch (_) {}
        }
        const queuedOn = await queueReplication(
          nodeId,
          'UPDATE',
          {
            stop_id: id,
            service_date: cleanDate,
            service_type,
            station_name,
            arrival_delay: Number(arrival_delay ?? 0),
          },
          newShard
        );
        results[nodeId] = { status: 'QUEUED', queuedOn, error: err.message };
      } finally {
        if (conn) conn.release();
      }
    })
  );

  return res.json({
    success: true,
    operation: 'UPDATE',
    stop_id: id,
    isolationLevel,
    delayMs: Number(delayMs || 0),
    targets,
    results,
  });
}

export async function deleteStop(req, res) {
  const id = Number(req.params.id || req.body?.stop_id);
  const isolationLevel = sanitizeIsolation(req.query.isolation || req.body?.isolation);

  if (!id) {
    return res.status(400).json({ success: false, error: 'Missing stop_id.' });
  }

  let fragmentNode = 2;
  for (const lookupNode of [1, 2, 3]) {
    try {
      const [existing] = await pools[lookupNode].query(
        `SELECT service_type FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`,
        [id]
      );
      if (existing.length) {
        fragmentNode = getFragmentNode(existing[0]);
        break;
      }
    } catch (_) {}
  }

  const targets = [1, fragmentNode];
  const results = {};

  await Promise.all(
    targets.map(async (nodeId) => {
      let conn;
      try {
        conn = await pools[nodeId].getConnection();
        await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await conn.beginTransaction();
        await conn.query(`DELETE FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`, [id]);
        await conn.commit();
        results[nodeId] = { status: 'COMMITTED' };
      } catch (err) {
        if (conn) {
          try { await conn.rollback(); } catch (_) {}
        }
        const queuedOn = await queueReplication(nodeId, 'DELETE', { stop_id: id }, fragmentNode);
        results[nodeId] = { status: 'QUEUED', queuedOn, error: err.message };
      } finally {
        if (conn) conn.release();
      }
    })
  );

  return res.json({
    success: true,
    operation: 'DELETE',
    stop_id: id,
    isolationLevel,
    targets,
    results,
  });
}

// ============================================================================
// 4. REPLICATION QUEUE RECOVERY (Uses log_id & stop_id schema columns)
// ============================================================================
export async function replayPendingQueue(req, res) {
  let totalPending = 0;
  let replayed = 0;
  const errors = [];

  for (const hostId of [1, 2, 3]) {
    try {
      const [pending] = await pools[hostId].query(
        `SELECT * FROM replication_queue WHERE status = 'PENDING' ORDER BY log_id ASC LIMIT 200`
      );
      totalPending += pending.length;

      for (const item of pending) {
        const payload = typeof item.payload === 'string' ? JSON.parse(item.payload) : item.payload;
        const target = Number(item.target_node);
        const stopId = Number(item.stop_id || payload?.stop_id);

        try {
          if (item.operation === 'INSERT') {
            await pools[target].query(
              `INSERT IGNORE INTO ${TABLE_NAME} (stop_id, service_date, service_type, station_name, arrival_delay, version)
               VALUES (?, ?, ?, ?, ?, ?)`,
              [
                stopId,
                String(payload.service_date).slice(0, 10),
                payload.service_type,
                payload.station_name,
                payload.arrival_delay ?? 0,
                payload.version ?? 1,
              ]
            );
          } else if (item.operation === 'UPDATE') {
            await pools[target].query(
              `UPDATE ${TABLE_NAME}
               SET service_date = ?, service_type = ?, station_name = ?, arrival_delay = ?, version = version + 1
               WHERE ${PK_COL} = ?`,
              [
                String(payload.service_date).slice(0, 10),
                payload.service_type,
                payload.station_name,
                payload.arrival_delay ?? 0,
                stopId,
              ]
            );
          } else if (item.operation === 'DELETE') {
            await pools[target].query(`DELETE FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`, [stopId]);
          }

          await pools[hostId].query(`UPDATE replication_queue SET status = 'APPLIED' WHERE log_id = ?`, [item.log_id]);
          replayed += 1;
        } catch (err) {
          errors.push({ hostId, itemId: item.log_id, target, error: err.message });
        }
      }
    } catch (_) {
      // Host node currently offline
    }
  }

  const result = { success: true, totalPending, replayed, errors };
  if (res) return res.json(result);
  return result;
}

// ============================================================================
// 5. CONCURRENCY SIMULATION HARNESS (Cases 1-4)
// ============================================================================
export async function simulateConcurrency(req, res) {
  const { caseType, itemId = 1, isolation = 'REPEATABLE READ', serviceType = 'Intercity' } = req.body;
  const isolationLevel = sanitizeIsolation(isolation);
  const id = Number(itemId);

  if (caseType === 'CASE_1_CONCURRENT_READS') {
    let fragmentNode = serviceType === 'Intercity' ? 2 : 3;
    try {
      const [metaRows] = await pools[1].query(
        `SELECT service_type FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`,
        [id]
      );
      if (metaRows.length > 0) {
        fragmentNode = getFragmentNode(metaRows[0]);
      }
    } catch (_) {
      // Fallback to serviceType from request
    }

    const [tx1, tx2] = await Promise.all([
      runReadTransaction({ txId: 'T1 (Reader 1)', nodeId: 1, itemId: id, isolationLevel, useSharedLock: true }),
      runReadTransaction({ txId: 'T2 (Reader 2)', nodeId: fragmentNode, itemId: id, isolationLevel, useSharedLock: true }),
    ]);

    const val1 = tx1.data ? `${tx1.data.arrival_delay}m (v${tx1.data.version})` : 'null';
    const val2 = tx2.data ? `${tx2.data.arrival_delay}m (v${tx2.data.version})` : 'null';

    return res.json({
      success: true,
      caseType,
      isolationLevel,
      summary: `Both T1 (Node 1) and T2 (Node ${fragmentNode}) acquired Shared (S) locks concurrently without blocking. T1 read ${val1}; T2 read ${val2}.`,
      transactions: [tx1, tx2],
    });
  }

  if (caseType === 'CASE_2_READ_WRITE_CONFLICT') {
    const startBase = Date.now();
    let conn1;
    let initialDelay = null;
    let writtenDelay = null;
    let targetShard = 2;
    let resolveXLock;
    const xLockAcquired = new Promise((resolve) => {
      resolveXLock = resolve;
    });

    const tx1Promise = (async () => {
      const tStart = Date.now();
      try {
        conn1 = await pools[1].getConnection();
        await conn1.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await conn1.beginTransaction();

        const [beforeRows] = await conn1.query(
          `SELECT service_date, service_type, station_name, arrival_delay, version FROM ${TABLE_NAME} WHERE ${PK_COL} = ? FOR UPDATE`,
          [id]
        );
        const rowBefore = beforeRows[0];
        initialDelay = rowBefore?.arrival_delay ?? 0;
        const oldVer = rowBefore?.version ?? 1;
        writtenDelay = Number(initialDelay) + 5;
        targetShard = getFragmentNode(rowBefore);

        await conn1.query(
          `UPDATE ${TABLE_NAME} SET arrival_delay = arrival_delay + 5, version = version + 1 WHERE ${PK_COL} = ?`,
          [id]
        );

        resolveXLock();

        await sleep(1200);
        await conn1.commit();

        // Replicate the committed update to the corresponding fragment node (Node 2 or Node 3)
        try {
          await pools[targetShard].query(
            `UPDATE ${TABLE_NAME} SET arrival_delay = ?, version = ? WHERE ${PK_COL} = ?`,
            [writtenDelay, oldVer + 1, id]
          );
        } catch (repErr) {
          await queueReplication(
            targetShard,
            'UPDATE',
            {
              stop_id: id,
              service_date: String(rowBefore?.service_date || '2026-12-05').slice(0, 10),
              service_type: rowBefore?.service_type || 'Intercity',
              station_name: rowBefore?.station_name || 'Unknown',
              arrival_delay: writtenDelay,
            },
            1
          );
        }

        return {
          txId: 'T1 (Writer)',
          nodeId: 1,
          replicatedToNode: targetShard,
          status: 'COMMITTED',
          isolationLevel,
          lockType: 'EXCLUSIVE (X-LOCK)',
          delta: '+5',
          beforeValue: initialDelay,
          afterValue: writtenDelay,
          actionDetail: `Wrote +5m on Node 1 & replicated to Node ${targetShard} (${initialDelay}m → ${writtenDelay}m, v${oldVer} → v${oldVer + 1})`,
          startOffsetMs: tStart - startBase,
          endOffsetMs: Date.now() - startBase,
          durationMs: Date.now() - tStart,
        };
      } catch (err) {
        resolveXLock();
        if (conn1) try { await conn1.rollback(); } catch (_) {}
        return {
          txId: 'T1 (Writer)',
          nodeId: 1,
          status: 'ABORTED',
          error: err.message,
          startOffsetMs: tStart - startBase,
          endOffsetMs: Date.now() - startBase,
          durationMs: Date.now() - tStart,
        };
      } finally {
        if (conn1) conn1.release();
      }
    })();

    await xLockAcquired;
    await sleep(100);

    const useSharedLock = isolationLevel === 'SERIALIZABLE';
    const tx2Raw = await runReadTransaction({
      txId: 'T2 (Reader)',
      nodeId: 1,
      itemId: id,
      isolationLevel,
      useSharedLock,
    });
    const tx1 = await tx1Promise;

    const readVal = tx2Raw.data?.arrival_delay;
    let behaviorNote = '';
    if (isolationLevel === 'READ UNCOMMITTED') {
      behaviorNote = `Dirty Read: T2 read T1's uncommitted value (${readVal}m) while T1 was still holding its X-lock.`;
    } else if (isolationLevel === 'SERIALIZABLE') {
      behaviorNote = `Blocked & Serialized: T2's S-lock waited until T1 committed (+5), then read the committed value (${readVal}m).`;
    } else {
      behaviorNote = `MVCC Snapshot Read: T2 did not block on T1's X-lock and read the pre-update snapshot (${readVal}m instead of ${writtenDelay}m).`;
    }

    return res.json({
      success: true,
      caseType,
      isolationLevel,
      summary: `T1 wrote +5 (${initialDelay}m → ${writtenDelay}m) and synced Node ${targetShard}. ${behaviorNote}`,
      transactions: [
        tx1,
        {
          ...tx2Raw,
          actionDetail: `Read delay = ${readVal ?? 'N/A'}m (v${tx2Raw.data?.version ?? '?'}) — ${
            readVal === writtenDelay ? 'Saw +5 write' : `Saw pre-write value (${initialDelay}m)`
          }`,
          startOffsetMs: tx2Raw.startOffsetMs - startBase,
          endOffsetMs: tx2Raw.endOffsetMs - startBase,
        },
      ],
    });
  }

  if (caseType === 'CASE_3_CONCURRENT_WRITES') {
    const startBase = Date.now();
    const runWriter = async (txId, delayBeforeStart, holdMs, delta) => {
      await sleep(delayBeforeStart);
      const tStart = Date.now();
      let conn;
      try {
        conn = await pools[1].getConnection();
        await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await conn.beginTransaction();

        const [beforeRows] = await conn.query(
          `SELECT arrival_delay, version FROM ${TABLE_NAME} WHERE ${PK_COL} = ? FOR UPDATE`,
          [id]
        );
        const beforeVal = Number(beforeRows[0]?.arrival_delay ?? 0);
        const oldVer = Number(beforeRows[0]?.version ?? 1);
        const afterVal = beforeVal + delta;

        await conn.query(
          `UPDATE ${TABLE_NAME} SET arrival_delay = arrival_delay + ?, version = version + 1 WHERE ${PK_COL} = ?`,
          [delta, id]
        );
        await sleep(holdMs);
        await conn.commit();

        return {
          txId,
          nodeId: 1,
          status: 'COMMITTED',
          isolationLevel,
          lockType: 'EXCLUSIVE (X-LOCK)',
          delta: `+${delta}`,
          beforeValue: beforeVal,
          afterValue: afterVal,
          actionDetail: `Wrote +${delta}m (${beforeVal}m → ${afterVal}m, v${oldVer} → v${oldVer + 1})`,
          startOffsetMs: tStart - startBase,
          endOffsetMs: Date.now() - startBase,
          durationMs: Date.now() - tStart,
        };
      } catch (err) {
        if (conn) try { await conn.rollback(); } catch (_) {}
        return {
          txId,
          nodeId: 1,
          status: 'ABORTED',
          error: err.message,
          startOffsetMs: tStart - startBase,
          endOffsetMs: Date.now() - startBase,
          durationMs: Date.now() - tStart,
        };
      } finally {
        if (conn) conn.release();
      }
    };

    const [tx1, tx2] = await Promise.all([
      runWriter('T1 (Writer A)', 0, 1000, 1),
      runWriter('T2 (Writer B)', 150, 200, 2),
    ]);

    return res.json({
      success: true,
      caseType,
      isolationLevel,
      summary: `T1 wrote +1 (${tx1.beforeValue}m → ${tx1.afterValue}m), then T2 waited for T1's X-lock to release before writing +2 (${tx2.beforeValue}m → ${tx2.afterValue}m). Net change: +3m.`,
      transactions: [tx1, tx2],
    });
  }

  if (caseType === 'CASE_4_PHANTOM_READ') {
    const startBase = Date.now();
    let conn1;
    const tx1Promise = (async () => {
      const tStart = Date.now();
      try {
        conn1 = await pools[1].getConnection();
        await conn1.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await conn1.beginTransaction();
        const [firstScan] = await conn1.query(
          `SELECT COUNT(*) AS cnt FROM ${TABLE_NAME} WHERE service_type = ?`,
          [serviceType]
        );
        await sleep(1200);
        const [secondScan] = await conn1.query(
          `SELECT COUNT(*) AS cnt FROM ${TABLE_NAME} WHERE service_type = ?`,
          [serviceType]
        );
        await conn1.commit();
        const c1 = firstScan[0].cnt;
        const c2 = secondScan[0].cnt;
        return {
          txId: 'T1 (Range Reader)',
          nodeId: 1,
          status: 'COMMITTED',
          isolationLevel,
          lockType: isolationLevel === 'SERIALIZABLE' ? 'NEXT-KEY S-LOCK' : 'MVCC SNAPSHOT',
          firstCount: c1,
          secondCount: c2,
          phantomObserved: c1 !== c2,
          actionDetail: `Scan 1 read ${c1} rows → Scan 2 read ${c2} rows (${c1 !== c2 ? `+${c2 - c1} phantom row seen` : 'consistent snapshot'})`,
          startOffsetMs: tStart - startBase,
          endOffsetMs: Date.now() - startBase,
          durationMs: Date.now() - tStart,
        };
      } catch (err) {
        if (conn1) try { await conn1.rollback(); } catch (_) {}
        return {
          txId: 'T1 (Range Reader)',
          nodeId: 1,
          status: 'ABORTED',
          error: err.message,
          startOffsetMs: tStart - startBase,
          endOffsetMs: Date.now() - startBase,
          durationMs: Date.now() - tStart,
        };
      } finally {
        if (conn1) conn1.release();
      }
    })();

    await sleep(200);
    const phantomId = Math.floor(800000 + Math.random() * 190000);
    let conn2;
    const t2Start = Date.now();
    let tx2;
    try {
      conn2 = await pools[1].getConnection();
      await conn2.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
      await conn2.beginTransaction();
      await conn2.query(
        `INSERT INTO ${TABLE_NAME} (stop_id, service_date, service_type, station_name, arrival_delay, version)
         VALUES (?, CURDATE(), ?, 'Phantom Test Station', 0, 1)`,
        [phantomId, serviceType]
      );
      await conn2.commit();
      tx2 = {
        txId: 'T2 (Range Inserter)',
        nodeId: 1,
        status: 'COMMITTED',
        lockType: 'EXCLUSIVE (X-LOCK)',
        insertedStopId: phantomId,
        actionDetail: `Inserted +1 new '${serviceType}' row (Stop #${phantomId})`,
        startOffsetMs: t2Start - startBase,
        endOffsetMs: Date.now() - startBase,
        durationMs: Date.now() - t2Start,
      };
    } catch (err) {
      if (conn2) try { await conn2.rollback(); } catch (_) {}
      tx2 = {
        txId: 'T2 (Range Inserter)',
        nodeId: 1,
        status: 'ABORTED',
        error: err.message,
        startOffsetMs: t2Start - startBase,
        endOffsetMs: Date.now() - startBase,
        durationMs: Date.now() - t2Start,
      };
    } finally {
      if (conn2) conn2.release();
    }

    const tx1 = await tx1Promise;
    return res.json({
      success: true,
      caseType,
      isolationLevel,
      summary: tx1.phantomObserved
        ? `T2 inserted +1 row (Stop #${phantomId}). Phantom read observed under ${isolationLevel}: T1's count changed from ${tx1.firstCount} to ${tx1.secondCount}.`
        : `T2 inserted +1 row (Stop #${phantomId}). No phantom read under ${isolationLevel}: T1's range count remained ${tx1.firstCount} rows.`,
      transactions: [tx1, tx2],
    });
  }

  return res.status(400).json({ success: false, error: 'Invalid caseType.' });
}

export async function simulateCase1(req, res) {
  req.body = { ...req.body, caseType: 'CASE_1_CONCURRENT_READS' };
  return simulateConcurrency(req, res);
}

export async function simulateCase2(req, res) {
  req.body = { ...req.body, caseType: 'CASE_2_READ_WRITE_CONFLICT' };
  return simulateConcurrency(req, res);
}

export async function simulateCase3(req, res) {
  req.body = { ...req.body, caseType: 'CASE_3_CONCURRENT_WRITES' };
  return simulateConcurrency(req, res);
}

export async function simulateCase4(req, res) {
  req.body = { ...req.body, caseType: 'CASE_4_PHANTOM_READ' };
  return simulateConcurrency(req, res);
}
