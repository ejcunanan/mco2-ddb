import { pools, CURRENT_NODE_ID } from '../config/db.js';

// ============================================================================
// SCHEMA & FRAGMENTATION CONFIGURATION
// ============================================================================
const TABLE_NAME = 'train_stops';
const PK_COL = 'stop_id';
const FRAG_COL = 'service_date'; // < '2025-03-16' -> Node 2, >= '2025-03-16' -> Node 3
const FRAG_SPLIT_VALUE = '2025-03-16';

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
  if (!record || record[FRAG_COL] === undefined || record[FRAG_COL] === null) {
    return 2;
  }
  return String(record[FRAG_COL]) < FRAG_SPLIT_VALUE ? 2 : 3;
}

async function queueReplication(targetNodeId, operation, payload) {
  try {
    await pools[1].query(
      `INSERT INTO replication_queue (target_node, operation, payload, status)
       VALUES (?, ?, ?, 'PENDING')`,
      [targetNodeId, operation, JSON.stringify(payload)]
    );
  } catch (err) {
    console.error(`Failed to log replication for Node ${targetNodeId}:`, err.message);
  }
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

    await new Promise((resolve) => setTimeout(resolve, 150));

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
      try {
        await conn.rollback();
      } catch (_) {}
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
// 1. CLUSTER HEALTH & LIVE ROW COUNTS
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
        const [sample] = await pools[id].query(
          `SELECT ${PK_COL} FROM ${TABLE_NAME} LIMIT 1`
        );

        nodes[id] = {
          nodeId: id,
          online: true,
          isCurrent: Number(CURRENT_NODE_ID) === id,
          estimatedRows: meta[0]?.est_rows ?? 0,
          hasData: sample.length > 0,
        };
      } catch (err) {
        nodes[id] = {
          nodeId: id,
          online: false,
          isCurrent: Number(CURRENT_NODE_ID) === id,
          estimatedRows: 0,
          error: err.message,
        };
      }
    })
  );

  let pendingQueue = 0;
  try {
    const [qRows] = await pools[1].query(
      `SELECT COUNT(*) AS cnt FROM replication_queue WHERE status = 'PENDING'`
    );
    pendingQueue = qRows[0]?.cnt ?? 0;
  } catch (_) {
    pendingQueue = 0;
  }

  return res.json({
    success: true,
    activeNode: Number(CURRENT_NODE_ID),
    pendingQueue,
    nodes,
  });
}

// ============================================================================
// 2. BOUNDED CRUD OPERATIONS (With Replication Fallback)
// ============================================================================
export async function readStops(req, res) {
  try {
    const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 20, 1), 100);
    const targetNode = parseInt(req.query.node, 10) || Number(CURRENT_NODE_ID) || 1;

    const [rows] = await pools[targetNode].query(
      `SELECT * FROM ${TABLE_NAME} LIMIT ?`,
      [limit]
    );

    return res.json({ success: true, nodeId: targetNode, count: rows.length, rows });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
}

export async function createStop(req, res) {
  const payload = req.body;
  const isolationLevel = sanitizeIsolation(payload.isolationLevel);
  const fragmentNode = getFragmentNode(payload);
  const targets = [1, fragmentNode];

  try {
    const record = { ...payload };
    delete record.isolationLevel;

    const cols = Object.keys(record);
    if (!cols.length) {
      return res.status(400).json({ success: false, error: 'Request body cannot be empty.' });
    }

    const placeholders = cols.map(() => '?').join(', ');
    const values = cols.map((c) => record[c]);
    const sql = `INSERT INTO ${TABLE_NAME} (${cols.join(', ')}) VALUES (${placeholders})`;

    const results = {};
    for (const nodeId of targets) {
      let conn;
      try {
        conn = await pools[nodeId].getConnection();
        await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await conn.beginTransaction();
        const [ins] = await conn.query(sql, values);
        await conn.commit();
        results[nodeId] = { status: 'COMMITTED', insertId: ins.insertId };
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

    return res.json({ success: true, targets, results });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
}

export async function updateStop(req, res) {
  const id = req.params.id || req.body[PK_COL];
  const isolationLevel = sanitizeIsolation(req.body.isolationLevel);

  try {
    const updates = { ...req.body };
    delete updates.isolationLevel;
    delete updates[PK_COL];

    const cols = Object.keys(updates);
    if (!id || !cols.length) {
      return res.status(400).json({ success: false, error: 'Missing record ID or update fields.' });
    }

    const [existing] = await pools[1].query(
      `SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`,
      [id]
    );
    const fragmentNode = existing.length ? getFragmentNode(existing[0]) : 2;
    const targets = [1, fragmentNode];

    const setClause = cols.map((c) => `${c} = ?`).join(', ');
    const values = [...cols.map((c) => updates[c]), id];
    const sql = `UPDATE ${TABLE_NAME} SET ${setClause} WHERE ${PK_COL} = ?`;

    const results = {};
    for (const nodeId of targets) {
      let conn;
      try {
        conn = await pools[nodeId].getConnection();
        await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await conn.beginTransaction();
        await conn.query(sql, values);
        await conn.commit();
        results[nodeId] = { status: 'COMMITTED' };
      } catch (err) {
        if (conn) {
          try { await conn.rollback(); } catch (_) {}
        }
        results[nodeId] = { status: 'QUEUED', error: err.message };
        await queueReplication(nodeId, 'UPDATE', { [PK_COL]: id, ...updates });
      } finally {
        if (conn) conn.release();
      }
    }

    return res.json({ success: true, id, targets, results });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
}

export async function deleteStop(req, res) {
  const id = req.params.id || req.body[PK_COL];
  const isolationLevel = sanitizeIsolation(req.body?.isolationLevel);

  try {
    if (!id) {
      return res.status(400).json({ success: false, error: 'Missing record ID.' });
    }

    const [existing] = await pools[1].query(
      `SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`,
      [id]
    );
    const fragmentNode = existing.length ? getFragmentNode(existing[0]) : 2;
    const targets = [1, fragmentNode];
    const sql = `DELETE FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`;

    const results = {};
    for (const nodeId of targets) {
      let conn;
      try {
        conn = await pools[nodeId].getConnection();
        await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
        await conn.beginTransaction();
        await conn.query(sql, [id]);
        await conn.commit();
        results[nodeId] = { status: 'COMMITTED' };
      } catch (err) {
        if (conn) {
          try { await conn.rollback(); } catch (_) {}
        }
        results[nodeId] = { status: 'QUEUED', error: err.message };
        await queueReplication(nodeId, 'DELETE', { [PK_COL]: id });
      } finally {
        if (conn) conn.release();
      }
    }

    return res.json({ success: true, id, targets, results });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
}

export async function replayPendingQueue(req, res) {
  try {
    const [pending] = await pools[1].query(
      `SELECT * FROM replication_queue WHERE status = 'PENDING' ORDER BY id ASC LIMIT 100`
    );

    let replayed = 0;
    for (const item of pending) {
      const payload = typeof item.payload === 'string' ? JSON.parse(item.payload) : item.payload;
      const target = item.target_node;

      try {
        if (item.operation === 'INSERT') {
          const cols = Object.keys(payload);
          const sql = `INSERT IGNORE INTO ${TABLE_NAME} (${cols.join(', ')}) VALUES (${cols.map(() => '?').join(', ')})`;
          await pools[target].query(sql, cols.map((c) => payload[c]));
        } else if (item.operation === 'UPDATE') {
          const idVal = payload[PK_COL];
          const cols = Object.keys(payload).filter((c) => c !== PK_COL);
          const sql = `UPDATE ${TABLE_NAME} SET ${cols.map((c) => `${c} = ?`).join(', ')} WHERE ${PK_COL} = ?`;
          await pools[target].query(sql, [...cols.map((c) => payload[c]), idVal]);
        } else if (item.operation === 'DELETE') {
          await pools[target].query(`DELETE FROM ${TABLE_NAME} WHERE ${PK_COL} = ?`, [payload[PK_COL]]);
        }

        await pools[1].query(`UPDATE replication_queue SET status = 'APPLIED' WHERE id = ?`, [item.id]);
        replayed += 1;
      } catch (_) {
        // Target node is still offline; keep row as PENDING
      }
    }

    const result = { success: true, totalPending: pending.length, replayed };
    if (res) return res.json(result);
    return result;
  } catch (err) {
    if (res) return res.status(500).json({ success: false, error: err.message });
    throw err;
  }
}

// ============================================================================
// 3. CASE #1: CONCURRENT READS ON THE SAME DATA ITEM ACROSS MULTIPLE NODES
// ============================================================================
export async function simulateCase1(req, res) {
  try {
    const isolationLevel = sanitizeIsolation(req.body.isolationLevel);

    let itemId = req.body.itemId;
    if (!itemId) {
      const [sample] = await pools[1].query(`SELECT * FROM ${TABLE_NAME} LIMIT 1`);
      if (!sample.length) {
        return res.status(404).json({
          success: false,
          error: `No records found in ${TABLE_NAME} on Node 1.`,
        });
      }
      itemId = sample[0][PK_COL];
    }

    const [masterRows] = await pools[1].query(
      `SELECT * FROM ${TABLE_NAME} WHERE ${PK_COL} = ? LIMIT 1`,
      [itemId]
    );

    if (!masterRows.length) {
      return res.status(404).json({
        success: false,
        error: `Record ${PK_COL}=${itemId} not found on Node 1.`,
      });
    }

    const fragmentNodeId = getFragmentNode(masterRows[0]);
    const t0 = Date.now();

    const [t1Result, t2Result] = await Promise.all([
      runReadTransaction({
        txId: 'T1',
        nodeId: 1,
        itemId,
        isolationLevel,
        useSharedLock: true,
      }),
      runReadTransaction({
        txId: 'T2',
        nodeId: fragmentNodeId,
        itemId,
        isolationLevel,
        useSharedLock: true,
      }),
    ]);

    const timeline = [t1Result, t2Result].map((tx) => ({
      ...tx,
      startMs: tx.startOffsetMs - t0,
      endMs: tx.endOffsetMs - t0,
    }));

    const bothCommitted = t1Result.status === 'COMMITTED' && t2Result.status === 'COMMITTED';
    const dataMatches = bothCommitted && JSON.stringify(t1Result.data) === JSON.stringify(t2Result.data);

    const [qRows] = await pools[1].query(
      `SELECT COUNT(*) AS cnt FROM replication_queue WHERE status = 'PENDING'`
    );
    const pendingReplicationCount = qRows[0]?.cnt ?? 0;

    return res.json({
      success: true,
      case: 'Case #1: Concurrent Multi-Node Read on Same Data Item',
      itemId,
      isolationLevel,
      nodesInvolved: [1, fragmentNodeId],
      concurrentOverlap:
        timeline[0].startMs < timeline[1].endMs && timeline[1].startMs < timeline[0].endMs,
      consistent: dataMatches && pendingReplicationCount === 0,
      pendingReplicationCount,
      summary: dataMatches
        ? `Consistent: T1 (Node 1) and T2 (Node ${fragmentNodeId}) acquired compatible Shared Locks concurrently, read identical state for ${PK_COL}=${itemId}, and left 0 pending replication logs.`
        : `Discrepancy detected between Node 1 and Node ${fragmentNodeId}.`,
      transactions: timeline,
    });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
}