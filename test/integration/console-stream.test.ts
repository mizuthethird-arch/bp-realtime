import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { randomUUID } from 'node:crypto';
import { Writable } from 'node:stream';
import WebSocket from 'ws';
import argon2 from 'argon2';
import { createApp } from '../../src/app.js';
import { parseEnv } from '../../src/config/env.js';
import { createLogger } from '../../src/logger.js';
import { createPool, type DbPool } from '../../src/db/pool.js';
import { runMigrations } from '../../src/db/migrate.js';
import { ROLE_IDS } from '../../src/db/seed/reference-data.js';
import { removeFloorUser } from '../helpers/floor-user.js';
import { seedLoginFixtures, clearLoginFixtures, VENUE_ID } from '../helpers/login-fixtures.js';
import { accessTokenFor } from '../helpers/access-token.js';
import { consoleStreamOf } from '../../src/realtime/console-stream.js';

// The console stream over a real WebSocket server: the cookie and Origin are checked on
// the upgrade and heartbeats keep sockets alive.

const env = parseEnv(process.env);
const ORIGIN = 'http://127.0.0.1:5283';
const STREAM = '/api/v1/console/stream';
const PASSWORD = 'Str0ng!Pass#1';
const OWNER = 'encargado@example.com';
const FLOOR = 'stream-floor@example.com';
const silent = new Writable({
  write: (_c, _e, cb) => {
    cb();
  },
});
const logger = createLogger('info', silent);

let pool: DbPool;
let server: http.Server;
let base = '';

beforeAll(async () => {
  pool = createPool(env);
  await runMigrations(pool);
  await removeFloorUser(pool, FLOOR);
  await seedLoginFixtures(pool);
  const floorId = randomUUID();
  await pool.query(
    `INSERT INTO identity_users (id, email, password_hash, display_name, kind)
     VALUES (?, ?, ?, 'Stream Floor', 'staff')`,
    [floorId, FLOOR, await argon2.hash(PASSWORD)],
  );
  await pool.query(
    `INSERT INTO identity_staff_members (id, venue_id, user_id, role_id, display_name, is_active)
     VALUES (?, ?, ?, ?, 'Stream Floor', 1)`,
    [randomUUID(), VENUE_ID, floorId, ROLE_IDS.floor],
  );
  const application = createApp({
    env: { ...env, CORS_ORIGINS: [ORIGIN] },
    logger,
    pool,
    consoleHeartbeatMs: 50,
  });
  server = http.createServer(application);
  server.on('upgrade', (req, socket, head) => {
    consoleStreamOf(application).onUpgrade(req, socket, head);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  base = `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`;
});

afterAll(async () => {
  await new Promise<void>((resolve) => {
    server.close(() => {
      resolve();
    });
  });
  await removeFloorUser(pool, FLOOR);
  await clearLoginFixtures(pool);
  await pool.end();
});

function accessFor(email: string): Promise<string> {
  return accessTokenFor(pool, env, email);
}

function open(cookie: string | null, origin = ORIGIN): WebSocket {
  const headers: Record<string, string> = { Origin: origin };
  if (cookie !== null) headers['Cookie'] = `bp_s_at=${cookie}`;
  return new WebSocket(base.replace('http', 'ws') + STREAM, { headers });
}

function ready(socket: WebSocket): Promise<void> {
  return new Promise((resolve, reject) => {
    socket.once('open', () => {
      resolve();
    });
    socket.once('error', reject);
  });
}

describe('console stream upgrade', () => {
  it('refuses an upgrade without a session cookie with 401', async () => {
    const socket = open(null);
    const error = await new Promise<Error>((resolve) => socket.once('error', resolve));
    expect(error.message).toContain('401');
  });

  it('refuses an upgrade from a foreign Origin with 403', async () => {
    const socket = open(await accessFor(OWNER), 'https://evil.example');
    const error = await new Promise<Error>((resolve) => socket.once('error', resolve));
    expect(error.message).toContain('403');
  });

  it('accepts a staff session', async () => {
    const socket = open(await accessFor(OWNER));
    await ready(socket);
    socket.close();
  });

  it('keeps sending heartbeat pings to an open console', async () => {
    const socket = open(await accessFor(FLOOR));
    await ready(socket);
    const pinged = new Promise<void>((resolve) =>
      socket.once('ping', () => {
        resolve();
      }),
    );
    await pinged;
    socket.close();
  });
});
