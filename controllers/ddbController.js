import { pools, CURRENT_NODE_ID } from '../config/db.js';

export const getClusterStatus = async (req, res) => {
  // TODO: Write your status & row count queries here
  res.json({
    currentNode: CURRENT_NODE_ID,
    nodes: {
      1: { online: true, rowCount: 0 },
      2: { online: true, rowCount: 0 },
      3: { online: true, rowCount: 0 }
    },
    localPendingQueue: 0
  });
};

export const readStops = async (req, res) => {
  const { isolation = 'REPEATABLE READ' } = req.query;
  // TODO: Write your SELECT query + transaction isolation logic here
  res.json({ sourceNode: CURRENT_NODE_ID, isolationLevel: isolation, count: 0, rows: [] });
};

export const createStop = async (req, res) => {
  const { stop_id } = req.body;
  // TODO: Write your distributed INSERT query here
  res.json({ operation: 'INSERT', stop_id, results: {} });
};

export const updateStop = async (req, res) => {
  const stopId = Number(req.params.stopId);
  // TODO: Write your distributed UPDATE query here
  res.json({ operation: 'UPDATE', stop_id: stopId, results: {} });
};

export const deleteStop = async (req, res) => {
  const stopId = Number(req.params.stopId);
  // TODO: Write your distributed DELETE query here
  res.json({ operation: 'DELETE', stop_id: stopId, results: {} });
};

export const replayPendingQueue = async () => {
  // TODO: Write your recovery queue replay logic here
  return { checked: 0, replayed: 0 };
};