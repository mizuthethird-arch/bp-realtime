import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import request from 'supertest';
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
import { loginCsrf } from '../helpers/login-csrf.js';
import { consoleStreamOf } from '../../src/realtime/console-stream.js';

// The console stream over a real WebSocket server: the cookie and Origin are checked on
// the upgrade, venue.status reaches every open console, and heartbeats keep sockets alive.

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
  await pool.query('DELETE FROM venue_order_pauses WHERE venue_id = ?', [VENUE_ID]);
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
    mailer: { send: () => Promise.resolve() },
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
  await pool.query('DELETE FROM venue_order_pauses WHERE venue_id = ?', [VENUE_ID]);
  await removeFloorUser(pool, FLOOR);
  await clearLoginFixtures(pool);
  await pool.end();
});

async function accessFor(email: string): Promise<string> {
  const res = await request(base)
    .post('/api/v1/staff/auth/login')
    .use(loginCsrf())
    .set('Origin', ORIGIN)
    .send({ email, password: PASSWORD });
  expect(res.status).toBe(200);
  const line = (res.headers['set-cookie'] as unknown as string[]).find((c) =>
    c.startsWith('bp_s_at='),
  );
  return (line ?? '').split(';')[0]?.slice('bp_s_at='.length) ?? '';
}

function open(cookie: string | null, origin = ORIGIN): WebSocket {
  const headers: Record<string, string> = { Origin: origin };
  if (cookie !== null) headers['Cookie'] = `bp_s_at=${cookie}`;
  return new WebSocket(base.replace('http', 'ws') + STREAM, { headers });
}

function nextMessage(socket: WebSocket): Promise<{ type: string; data: unknown; at: string }> {
  return new Promise((resolve, reject) => {
    socket.once('message', (raw: Buffer) => {
      resolve(JSON.parse(raw.toString('utf8')) as { type: string; data: unknown; at: string });
    });
    socket.once('error', reject);
  });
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

  it('accepts a staff session and sends venue.status when the bar pauses', async () => {
    const owner = await accessFor(OWNER);
    const socket = open(owner);
    await ready(socket);

    const pausing = request(base)
      .post('/api/v1/venue/pause')
      .set('Origin', ORIGIN)
      .set('Cookie', `bp_s_at=${owner}; bp_csrf=stream-csrf`)
      .set('X-CSRF-Token', 'stream-csrf')
      .send({ duration: '15m' });
    const event = nextMessage(socket);
    expect((await pausing).status).toBe(200);

    const message = await event;
    expect(message.type).toBe('venue.status');
    expect(message.data).toMatchObject({ paused: true });
    expect(typeof message.at).toBe('string');
    socket.close();
  });

  it('sends venue.status with paused false when the bar resumes', async () => {
    const owner = await accessFor(OWNER);
    const socket = open(owner);
    await ready(socket);

    const resuming = request(base)
      .delete('/api/v1/venue/pause')
      .set('Origin', ORIGIN)
      .set('Cookie', `bp_s_at=${owner}; bp_csrf=stream-csrf`)
      .set('X-CSRF-Token', 'stream-csrf');
    const event = nextMessage(socket);
    expect((await resuming).status).toBe(200);

    expect(await event).toMatchObject({ type: 'venue.status', data: { paused: false } });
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

  it('stops sending to a console after it closes, without failing the others', async () => {
    const owner = await accessFor(OWNER);
    const gone = open(owner);
    const kept = open(owner);
    await Promise.all([ready(gone), ready(kept)]);
    gone.close();
    await new Promise((resolve) => setTimeout(resolve, 50));

    const event = nextMessage(kept);
    await request(base)
      .post('/api/v1/venue/pause')
      .set('Origin', ORIGIN)
      .set('Cookie', `bp_s_at=${owner}; bp_csrf=stream-csrf`)
      .set('X-CSRF-Token', 'stream-csrf')
      .send({ duration: '30m' });

    expect(await event).toMatchObject({ type: 'venue.status' });
    kept.close();
    await request(base)
      .delete('/api/v1/venue/pause')
      .set('Origin', ORIGIN)
      .set('Cookie', `bp_s_at=${owner}; bp_csrf=stream-csrf`)
      .set('X-CSRF-Token', 'stream-csrf');
  });
});
