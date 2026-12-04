import express from 'express';
import {
  getClusterStatus,
  readStops,
  createStop,
  updateStop,
  deleteStop,
  replayPendingQueue,
  simulateConcurrency,
  simulateCase1,
  simulateCase2,
  simulateCase3,
  simulateCase4,
} from '../controllers/ddbController.js';

const router = express.Router();

router.get('/status', getClusterStatus);
router.get('/stops', readStops);
router.post('/stops', createStop);
router.put('/stops/:id', updateStop);
router.delete('/stops/:id', deleteStop);
router.post('/recover', replayPendingQueue);
router.post('/replication/replay', replayPendingQueue);
router.post('/simulate/concurrency', simulateConcurrency);
router.post('/simulate/case1', simulateCase1);
router.post('/simulate/case2', simulateCase2);
router.post('/simulate/case3', simulateCase3);
router.post('/simulate/case4', simulateCase4);

export default router;