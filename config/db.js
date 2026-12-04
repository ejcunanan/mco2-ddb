import mysql from 'mysql2/promise';
import dotenv from 'dotenv';

dotenv.config();

export const CURRENT_NODE_ID = Number(process.env.NODE_ID || 1);

const dbConfigBase = {
  user: process.env.DB_USER || 'ddb_admin',
  password: process.env.DB_PASSWORD || 'StrongPass123!',
  database: process.env.DB_NAME || 'mco2_ddb',
  waitForConnections: true,
  connectionLimit: 10,
  connectTimeout: 2000,
  allowPublicKeyRetrieval: true
};

export const pools = {
  1: mysql.createPool({ ...dbConfigBase, host: process.env.NODE1_HOST || '10.20.200.79', port: Number(process.env.NODE1_PORT || 3306) }),
  2: mysql.createPool({ ...dbConfigBase, host: process.env.NODE2_HOST || '10.20.200.80', port: Number(process.env.NODE2_PORT || 3306) }),
  3: mysql.createPool({ ...dbConfigBase, host: process.env.NODE3_HOST || '10.20.200.81', port: Number(process.env.NODE3_PORT || 3306) })
};