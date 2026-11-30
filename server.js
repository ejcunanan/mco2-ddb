import express from 'express';
import dotenv from 'dotenv';
import path from 'path';
import { fileURLToPath } from 'url';
import apiRoutes from './routes/api.js';
import { CURRENT_NODE_ID } from './config/db.js';
import { replayPendingQueue } from './controllers/ddbController.js';

dotenv.config();

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const PORT = Number(process.env.PORT || 80);

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));
app.use('/api', apiRoutes);

// Poll every 5 seconds to replay queued writes once downed nodes recover
setInterval(() => {
  replayPendingQueue().catch(() => {});
}, 5000);

app.listen(PORT, '0.0.0.0', () => {
  console.log(`[Node ${CURRENT_NODE_ID}] DDB Server listening on http://0.0.0.0:${PORT}`);
});