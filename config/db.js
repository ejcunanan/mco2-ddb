import mysql from 'mysql2/promise';
import dotenv from 'dotenv';

dotenv.config();

export const CURRENT_NODE_ID = Number(process.env.NODE_ID || 1);

const baseConfig = {
  user: process.env.DB_USER,
  password: process.env.DB_PASSWORD,
  database: process.env.DB_NAME,
  waitForConnections: true,
  connectionLimit: 10,
  connectTimeout: 2500
};

export const pools = {
  1: mysql.createPool({ ...baseConfig, host: process.env.NODE1_IP }),
  2: mysql.createPool({ ...baseConfig, host: process.env.NODE2_IP }),
  3: mysql.createPool({ ...baseConfig, host: process.env.NODE3_IP })
};

/**
 * Horizontal fragmentation rule:
 * - Node 1 (Central) always stores a full replica.
 * - Node 2 stores 'Intercity' services.
 * - Node 3 stores all non-'Intercity' services (Sprinter, ICE, etc.).
 */
export function getFragmentNodeId(serviceType) {
  return String(serviceType).trim().toLowerCase() === 'intercity' ? 2 : 3;
}
