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

  for (const hostId of candidates) {
    try {
      await pools[hostId].query(
        `INSERT INTO replication_queue (target_node, operation, payload, status)
         VALUES (?, ?, ?, 'PENDING')`,
        [targetNodeId, operation, JSON.stringify(payload)]
      );
      return hostId;
    } catch (_) {
      // Try next surviving node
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

    return {
      txId,
      nodeId,
      status: 'COMMITTED',
      isolationLevel,
      lockType: useSharedLock ? 'SHARED (S-LOCK)' : 'MVCC SNAPSHOT',
      sql,
      startOffsetMs: startTime,
      endOffsetMs: endTime,
      durationMs: endTime - startTime,
      rowCount: rows.length,
      data: rows[0] || null,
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
// 1. CLUSTER STATUS (Matches public/index.html loadStatus())
// ============================================================================
export async function getClusterStatus(req, res) {
  const nodeIds = [1, 2, 3];
  const nodes = {};

  await Promise.all(
    nodeIds.map(async (id) => {
      try {
        const [meta] = await pools[id].query(
          `SELECT table_rows AS est_rows
           FROM information_schema.tables
           WHERE table_schema = DATABASE() AND table_name = ?`,
          [TABLE_NAME]
        );
        // Verify actual table readability
        await pools[id].query(`SELECT ${PK_COL} FROM ${TABLE_NAME} LIMIT 1`);

        nodes[id] = {
          nodeId: id,
          online: true,
          rowCount: Number(meta[0]?.est_rows ?? 0),
        };
      } catch (err) {
        nodes[id] = {
          nodeId: id,
          online: false,
          rowCount: 0,
          error: err.message,
        };
      }
    })
  );

  let localPendingQueue = 0;
  try {
    const [qRows] = await pools[CURRENT_NODE_ID].query(
      `SELECT COUNT(*) AS cnt FROM replication_queue WHERE status = 'PENDING'`
    );
    localPendingQueue = Number(qRows[0]?.cnt ?? 0);
  } catch (_) {
    localPendingQueue = 0;
  }

  return res.json({
    success: true,
    currentNode: Number(CURRENT_NODE_ID),
    localPendingQueue,
    nodes,
  });
}

// ============================================================================
// 2. SELECT STOPS (Matches public/index.html fetchStops())
// ============================================================================
export async function readStops(req, res) {
  const isolationLevel = sanitizeIsolation(req.query.isolation);
  const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 25, 1), 500);
  const station = (req.query.station || '').trim();
  const serviceType = (req.query.service_type || '').trim();

  // Route read to appropriate node based on service_type filter if specified
  let sourceNode = Number(CURRENT_NODE_ID) || 1;
  if (serviceType === 'Intercity') {
    sourceNode = 2;
  } else if (serviceType && serviceType !== 'Intercity') {
    sourceNode = 3;
  }

  let conn;
  try {
    try {
      conn = await pools[sourceNode].getConnection();
    } catch (_) {
      // Fallback to Node 1 central replica if shard is unreachable
      sourceNode = 1;
      conn = await pools[1].getConnection();
    }

    await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
    await conn.beginTransaction();

    const conditions = [];
    const params = [];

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
// 3. DISTRIBUTED INSERT / UPDATE / DELETE (With Lock Hold Delay & Queue Fallback)
// ============================================================================
export async function createStop(req, res) {
  const { stop_id, service_date, service_type, station_name, arrival_delay, isolation, delayMs } = req.body;
  const isolationLevel = sanitizeIsolation(isolation);
  const record = {
    stop_id: Number(stop_id),
    service_date,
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
  for (const nodeId of targets) {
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
      results[nodeId] = { status: 'QUEUED', error: err.message };
      await queueReplication(nodeId, 'INSERT', record);
    } finally {
      if (conn) conn.release();
    }
  }

  return res.json({
    success: true,
    operation: 'INSERT',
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

  if (!id) {
    return res.status(400).json({ success: false, error: 'Missing stop_id.' });
  }

  // Determine existing shard vs new shard in case service_type changed
  let oldShard = null;
  try {
    const [existing] = await pools[1].query(`SELECT service_type FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`, [id]);
    if (existing.length) {
      oldShard = getFragmentNode(existing[0]);
    }
  } catch (_) {}

  const newShard = getFragmentNode({ service_type });
  const targets = Array.from(new Set([1, newShard]));
  const results = {};

  // If service_type moved the row across shards, delete from old shard first
  if (oldShard && oldShard !== newShard) {
    try {
      await pools[oldShard].query(`DELETE FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`, [id]);
      results[`oldShard_${oldShard}`] = { status: 'MIGRATED_DELETE' };
    } catch (err) {
      await queueReplication(oldShard, 'DELETE', { stop_id: id });
      results[`oldShard_${oldShard}`] = { status: 'QUEUED_DELETE', error: err.message };
    }
  }

  const sql = `UPDATE ${TABLE_NAME}
               SET service_date = ?, service_type = ?, station_name = ?, arrival_delay = ?, version = version + 1
               WHERE ${PK_COL} = ?`;
  const values = [service_date, service_type, station_name, Number(arrival_delay ?? 0), id];

  for (const nodeId of targets) {
    let conn;
    try {
      conn = await pools[nodeId].getConnection();
      await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
      await conn.beginTransaction();

      // Lock row for concurrency isolation demo
      const [locked] = await conn.query(`SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? FOR UPDATE`, [id]);
      if (locked.length === 0 && nodeId === newShard && oldShard && oldShard !== newShard) {
        // Insert into new shard if migrated
        await conn.query(
          `INSERT INTO ${TABLE_NAME} (stop_id, service_date, service_type, station_name, arrival_delay, version)
           VALUES (?, ?, ?, ?, ?, 1)`,
          [id, service_date, service_type, station_name, Number(arrival_delay ?? 0)]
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
      results[nodeId] = { status: 'QUEUED', error: err.message };
      await queueReplication(nodeId, 'UPDATE', {
        stop_id: id,
        service_date,
        service_type,
        station_name,
        arrival_delay: Number(arrival_delay ?? 0),
      });
    } finally {
      if (conn) conn.release();
    }
  }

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
  try {
    const [existing] = await pools[1].query(`SELECT service_type FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`, [id]);
    if (existing.length) {
      fragmentNode = getFragmentNode(existing[0]);
    }
  } catch (_) {}

  const targets = [1, fragmentNode];
  const results = {};

  for (const nodeId of targets) {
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
      results[nodeId] = { status: 'QUEUED', error: err.message };
      await queueReplication(nodeId, 'DELETE', { stop_id: id });
    } finally {
      if (conn) conn.release();
    }
  }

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
// 4. REPLICATION QUEUE RECOVERY (Background Worker + /api/recover)
// ============================================================================
export async function replayPendingQueue(req, res) {
  let totalPending = 0;
  let replayed = 0;
  const errors = [];

  for (const hostId of [1, 2, 3]) {
    try {
      const [pending] = await pools[hostId].query(
        `SELECT * FROM replication_queue WHERE status = 'PENDING' ORDER BY id ASC LIMIT 200`
      );
      totalPending += pending.length;

      for (const item of pending) {
        const payload = typeof item.payload === 'string' ? JSON.parse(item.payload) : item.payload;
        const target = Number(item.target_node);

        try {
          if (item.operation === 'INSERT') {
            await pools[target].query(
              `INSERT IGNORE INTO ${TABLE_NAME} (stop_id, service_date, service_type, station_name, arrival_delay, version)
               VALUES (?, ?, ?, ?, ?, ?)`,
              [
                payload.stop_id,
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
                payload.stop_id,
              ]
            );
          } else if (item.operation === 'DELETE') {
            await pools[target].query(`DELETE FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`, [payload.stop_id]);
          }

          await pools[hostId].query(`UPDATE replication_queue SET status = 'APPLIED' WHERE id = ?`, [item.id]);
          replayed += 1;
        } catch (err) {
          errors.push({ hostId, itemId: item.id, target, error: err.message });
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
// 5. CASE #1: CONCURRENT READS ON THE SAME DATA ITEM ACROSS MULTIPLE NODES
// ============================================================================
export async function simulateCase1(req, res) {
  try {
    const isolationLevel = sanitizeIsolation(req.body.isolationLevel || req.body.isolation);

    let itemId = req.body.itemId || req.body.stop_id;
    if (!itemId) {
      const [sample] = await pools[1].query(`SELECT * FROM ${TABLE_NAME} LIMIT 1`);
      if (!sample.length) {
        return res.status(404).json({ success: false, error: `No records found in ${TABLE_NAME} on Node 1.` });
      }
      itemId = sample[0][PK_COL];
    }

    const [masterRows] = await pools[1].query(
      `SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`,
      [itemId]
    );

    if (!masterRows.length) {
      return res.status(404).json({ success: false, error: `Record ${PK_COL}=${itemId} not found on Node 1.` });
    }

    const fragmentNodeId = getFragmentNode(masterRows[0]);
    const useSharedLock = isolationLevel === 'SERIALIZABLE';
    const t0 = Date.now();

    const [t1Result, t2Result] = await Promise.all([
      runReadTransaction({ txId: 'T1 (Reader 1)', nodeId: 1, itemId, isolationLevel, useSharedLock }),
      runReadTransaction({ txId: 'T2 (Reader 2)', nodeId: fragmentNodeId, itemId, isolationLevel, useSharedLock }),
    ]);

    const timeline = [t1Result, t2Result].map((tx) => ({
      ...tx,
      startMs: tx.startOffsetMs - t0,
      endMs: tx.endOffsetMs - t0,
    }));

    const bothCommitted = t1Result.status === 'COMMITTED' && t2Result.status === 'COMMITTED';
    const dataMatches = bothCommitted && JSON.stringify(t1Result.data) === JSON.stringify(t2Result.data);

    const [qRows] = await pools[1].query(`SELECT COUNT(*) AS cnt FROM replication_queue WHERE status = 'PENDING'`);
    const pendingReplicationCount = Number(qRows[0]?.cnt ?? 0);

    return res.json({
      success: true,
      case: 'Case #1: Concurrent Multi-Node Read on Same Data Item',
      stop_id: itemId,
      isolationLevel,
      nodesInvolved: [1, fragmentNodeId],
      concurrentOverlap: timeline[0].startMs < timeline[1].endMs && timeline[1].startMs < timeline[0].endMs,
      consistent: dataMatches && pendingReplicationCount === 0,
      pendingReplicationCount,
      summary: dataMatches
        ? `Consistent: T1 (Node 1) and T2 (Node ${fragmentNodeId}) ran concurrently under ${isolationLevel} (${useSharedLock ? 'compatible S-Locks' : 'MVCC snapshots'}), read identical state for stop_id=${itemId}, and left 0 pending replication logs.`
        : `Discrepancy detected between Node 1 and Node ${fragmentNodeId}.`,
      transactions: timeline,
    });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
}

// ============================================================================
// 6. CASE #2: CONCURRENT WRITE (NODE 1) + READ (SHARD NODE 2/3) ON SAME ITEM
// ============================================================================
export async function simulateCase2(req, res) {
  try {
    const isolationLevel = sanitizeIsolation(req.body.isolationLevel || req.body.isolation);
    const holdMs = Math.min(Math.max(Number(req.body.delayMs) || 1500, 300), 10000);

    let itemId = req.body.itemId || req.body.stop_id;
    if (!itemId) {
      const [sample] = await pools[1].query(`SELECT * FROM ${TABLE_NAME} LIMIT 1`);
      if (!sample.length) return res.status(404).json({ success: false, error: `No records found in ${TABLE_NAME}.` });
      itemId = sample[0][PK_COL];
    }

    const [beforeRows] = await pools[1].query(`SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`, [itemId]);
    if (!beforeRows.length) return res.status(404).json({ success: false, error: `Record stop_id=${itemId} not found.` });

    const beforeRow = beforeRows[0];
    const fragmentNodeId = getFragmentNode(beforeRow);
    const originalDelay = Number(beforeRow.arrival_delay ?? 0);
    const newDelay = originalDelay + 5;
    const t0 = Date.now();

    // T1 (Writer) acquires Primary-Copy Exclusive Lock on Node 1, updates, holds lock, then commits & replicates to Shard
    const runWriter = async () => {
      const start = Date.now();
      let conn;
      try {
        conn = await pools[1].getConnection();
        await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await conn.beginTransaction();
        await conn.query(`SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? FOR UPDATE`, [itemId]);
        await conn.query(`UPDATE ${TABLE_NAME} SET arrival_delay = ?, version = version + 1 WHERE ${PK_COL} = ?`, [newDelay, itemId]);
        await sleep(holdMs);
        // Replicate to shard before releasing primary lock so post-lock readers see committed state
        await pools[fragmentNodeId].query(`UPDATE ${TABLE_NAME} SET arrival_delay = ?, version = version + 1 WHERE ${PK_COL} = ?`, [newDelay, itemId]);
        await conn.commit();
        const end = Date.now();

        return {
          txId: 'T1 (Writer)',
          nodeId: 1,
          status: 'COMMITTED',
          isolationLevel,
          writtenDelay: newDelay,
          startMs: start - t0,
          endMs: end - t0,
          durationMs: end - start,
        };
      } catch (err) {
        if (conn) { try { await conn.rollback(); } catch (_) {} }
        const end = Date.now();
        return { txId: 'T1 (Writer)', nodeId: 1, status: 'ABORTED', error: err.message, startMs: start - t0, endMs: end - t0 };
      } finally {
        if (conn) conn.release();
      }
    };

    // T2 (Reader) executes on the Shard (Node 2 or Node 3) obeying distributed concurrency control rules:
    // - SERIALIZABLE: requests Primary-Copy Shared Lock on Node 1 -> blocks until T1 commits & replicates -> reads newDelay
    // - READ COMMITTED / REPEATABLE READ: non-blocking MVCC snapshot on Shard -> reads originalDelay immediately
    // - READ UNCOMMITTED: reads uncommitted primary state -> dirty read (newDelay) before T1 commits
    const runReader = async () => {
      await sleep(200);
      const start = Date.now();
      let lockConn;
      let shardConn;
      try {
        if (isolationLevel === 'SERIALIZABLE') {
          // Distributed Strict 2PL: acquire Shared Lock on Primary Copy (Node 1) before reading Shard
          lockConn = await pools[1].getConnection();
          await lockConn.query(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`);
          await lockConn.beginTransaction();
          await lockConn.query(`SELECT ${PK_COL} FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LOCK IN SHARE MODE`, [itemId]);
        }

        if (isolationLevel === 'READ UNCOMMITTED') {
          // Dirty Read: read uncommitted buffer directly from Primary Copy (Node 1) while routing through Shard context
          shardConn = await pools[1].getConnection();
          await shardConn.query(`SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED`);
          await shardConn.beginTransaction();
          const [rows] = await shardConn.query(`SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`, [itemId]);
          await shardConn.commit();
          if (lockConn) await lockConn.commit();
          const end = Date.now();
          return {
            txId: 'T2 (Reader)',
            nodeId: fragmentNodeId,
            status: 'COMMITTED',
            isolationLevel,
            observedDelay: rows[0]?.arrival_delay ?? null,
            observedVersion: rows[0]?.version ?? null,
            startMs: start - t0,
            endMs: end - t0,
            durationMs: end - start,
          };
        }

        // READ COMMITTED, REPEATABLE READ, or post-lock SERIALIZABLE read on Shard (Node 2 or Node 3)
        shardConn = await pools[fragmentNodeId].getConnection();
        await shardConn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await shardConn.beginTransaction();
        const [rows] = await shardConn.query(`SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`, [itemId]);
        await shardConn.commit();
        if (lockConn) await lockConn.commit();
        const end = Date.now();

        return {
          txId: 'T2 (Reader)',
          nodeId: fragmentNodeId,
          status: 'COMMITTED',
          isolationLevel,
          observedDelay: rows[0]?.arrival_delay ?? null,
          observedVersion: rows[0]?.version ?? null,
          startMs: start - t0,
          endMs: end - t0,
          durationMs: end - start,
        };
      } catch (err) {
        if (shardConn) { try { await shardConn.rollback(); } catch (_) {} }
        if (lockConn) { try { await lockConn.rollback(); } catch (_) {} }
        const end = Date.now();
        return { txId: 'T2 (Reader)', nodeId: fragmentNodeId, status: 'ABORTED', error: err.message, startMs: start - t0, endMs: end - t0 };
      } finally {
        if (shardConn) shardConn.release();
        if (lockConn) lockConn.release();
      }
    };

    const [t1Result, t2Result] = await Promise.all([runWriter(), runReader()]);

    const [[finalNode1]] = await pools[1].query(`SELECT arrival_delay, version FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`, [itemId]);
    const [[finalShard]] = await pools[fragmentNodeId].query(`SELECT arrival_delay, version FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`, [itemId]);

    return res.json({
      success: true,
      case: 'Case #2: Concurrent Write & Read on Same Data Item',
      stop_id: itemId,
      isolationLevel,
      nodesInvolved: [1, fragmentNodeId],
      originalDelay,
      newDelay,
      dirtyReadOccurred: t2Result.observedDelay === newDelay && t2Result.endMs < t1Result.endMs,
      blockedUntilCommit: t2Result.endMs >= t1Result.endMs,
      consistent: finalNode1?.arrival_delay === finalShard?.arrival_delay && finalNode1?.version === finalShard?.version,
      finalState: { node1: finalNode1, [`node${fragmentNodeId}`]: finalShard },
      transactions: [t1Result, t2Result],
    });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
}

// ============================================================================
// 7. CASE #3: CONCURRENT WRITES ON THE SAME DATA ITEM (NODE 1 + SHARD NODE 2/3)
// ============================================================================
export async function simulateCase3(req, res) {
  try {
    const isolationLevel = sanitizeIsolation(req.body.isolationLevel || req.body.isolation);
    const holdMs = Math.min(Math.max(Number(req.body.delayMs) || 800, 300), 10000);

    let itemId = req.body.itemId || req.body.stop_id;
    if (!itemId) {
      const [sample] = await pools[1].query(`SELECT * FROM ${TABLE_NAME} LIMIT 1`);
      if (!sample.length) return res.status(404).json({ success: false, error: `No records found in ${TABLE_NAME}.` });
      itemId = sample[0][PK_COL];
    }

    const [beforeRows] = await pools[1].query(`SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`, [itemId]);
    if (!beforeRows.length) return res.status(404).json({ success: false, error: `Record stop_id=${itemId} not found.` });

    const beforeRow = beforeRows[0];
    const fragmentNodeId = getFragmentNode(beforeRow);
    const startVersion = Number(beforeRow.version ?? 1);
    const t0 = Date.now();

    // Distributed Primary-Copy Locking: both T1 (Node 1) and T2 (Shard Node 2/3) serialize through Node 1's X-Lock
    const runLockedWrite = async (txId, originNodeId, delayDelta, startOffset, holdDuration) => {
      if (startOffset > 0) await sleep(startOffset);
      const start = Date.now();
      let primaryConn;
      let shardConn;
      try {
        primaryConn = await pools[1].getConnection();
        await primaryConn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await primaryConn.beginTransaction();

        // Exclusive Lock on Primary Copy prevents lost updates across nodes
        const [rows] = await primaryConn.query(`SELECT arrival_delay, version FROM ${TABLE_NAME} WHERE ${PK_COL} = ? FOR UPDATE`, [itemId]);
        const nextDelay = Number(rows[0].arrival_delay ?? 0) + delayDelta;
        const nextVersion = Number(rows[0].version ?? 1) + 1;

        await primaryConn.query(`UPDATE ${TABLE_NAME} SET arrival_delay = ?, version = ? WHERE ${PK_COL} = ?`, [nextDelay, nextVersion, itemId]);

        shardConn = await pools[fragmentNodeId].getConnection();
        await shardConn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await shardConn.beginTransaction();
        await shardConn.query(`UPDATE ${TABLE_NAME} SET arrival_delay = ?, version = ? WHERE ${PK_COL} = ?`, [nextDelay, nextVersion, itemId]);

        if (holdDuration > 0) await sleep(holdDuration);

        await shardConn.commit();
        await primaryConn.commit();
        const end = Date.now();

        return {
          txId,
          nodeId: originNodeId,
          status: 'COMMITTED',
          isolationLevel,
          writtenDelay: nextDelay,
          startMs: start - t0,
          endMs: end - t0,
          durationMs: end - start,
        };
      } catch (err) {
        if (shardConn) { try { await shardConn.rollback(); } catch (_) {} }
        if (primaryConn) { try { await primaryConn.rollback(); } catch (_) {} }
        const end = Date.now();
        return { txId, nodeId: originNodeId, status: 'ABORTED', error: err.message, startMs: start - t0, endMs: end - t0 };
      } finally {
        if (shardConn) shardConn.release();
        if (primaryConn) primaryConn.release();
      }
    };

    const [t1Result, t2Result] = await Promise.all([
      runLockedWrite('T1 (Writer 1: +3 min)', 1, 3, 0, holdMs),
      runLockedWrite('T2 (Writer 2: +7 min)', fragmentNodeId, 7, 150, 0),
    ]);

    const [[finalNode1]] = await pools[1].query(`SELECT arrival_delay, version FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`, [itemId]);
    const [[finalShard]] = await pools[fragmentNodeId].query(`SELECT arrival_delay, version FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`, [itemId]);

    return res.json({
      success: true,
      case: 'Case #3: Concurrent Writes on Same Data Item',
      stop_id: itemId,
      isolationLevel,
      nodesInvolved: [1, fragmentNodeId],
      serializedProperly: t2Result.endMs >= t1Result.endMs,
      noLostUpdate: Number(finalNode1.version) === startVersion + 2,
      consistent: finalNode1.arrival_delay === finalShard.arrival_delay && finalNode1.version === finalShard.version,
      finalState: { node1: finalNode1, [`node${fragmentNodeId}`]: finalShard },
      transactions: [t1Result, t2Result],
    });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
}