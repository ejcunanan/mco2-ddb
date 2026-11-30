import express from 'express';
import {
  getClusterStatus,
  readStops,
  createStop,
  updateStop,
  deleteStop,
  replayPendingQueue
} from '../controllers/ddbController.js';

const router = express.Router();

router.get('/status', getClusterStatus);
router.get('/stops', readStops);
router.post('/stops', createStop);
router.put('/stops/:stopId', updateStop);
router.delete('/stops/:stopId', deleteStop);
router.post('/recover', async (req, res) => {
  try {
    const result = await replayPendingQueue();
    res.json({ success: true, ...result });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

export default router;