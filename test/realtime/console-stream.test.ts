import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import WebSocket from 'ws';
import { createConsoleStream, type ConsoleStream } from '../../src/realtime/console-stream.js';
import { createEventHub, type EventHub } from '../../src/realtime/event-hub.js';

// The upgrade rules with stubbed dependencies: path, Origin, cookie, session and permission.

const ORIGIN = 'http://127.0.0.1:5283';
const COOKIE = 'bp_s_at';
const HEARTBEAT_MS = 30;

interface Scenario {
  verified: boolean;
  sessionActive: boolean;
  permissions: string[];
  broken?: boolean;
}

let scenario: Scenario = { verified: true, sessionActive: true, permissions: ['orders.view'] };
let hub: EventHub;
let stream: ConsoleStream;
let server: http.Server;
let base = '';

beforeAll(async () => {
  hub = createEventHub();
  stream = createConsoleStream({
    accessCookieName: COOKIE,
    verifyAccess: () =>
      Promise.resolve(
        scenario.verified
          ? { sub: 'u', sid: 's', stf: 'f', vid: 'v', rol: 'owner', amr: 'password' as const }
          : null,
      ),
    isSessionAndStaffActive: () => Promise.resolve(scenario.sessionActive),
    permissionsForRole: () =>
      scenario.broken
        ? Promise.reject(new Error('database is down'))
        : Promise.resolve(scenario.permissions),
    allowedOrigins: [ORIGIN],
    hub,
    heartbeatMs: HEARTBEAT_MS,
  });
  server = http.createServer((_req, res) => {
    res.statusCode = 404;
    res.end();
  });
  server.on('upgrade', (req, socket, head) => {
    stream.onUpgrade(req, socket, head);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  base = `ws://127.0.0.1:${String((server.address() as AddressInfo).port)}`;
});

afterAll(async () => {
  stream.close();
  await new Promise<void>((resolve) => {
    server.close(() => {
      resolve();
    });
  });
});

function connect(
  path: string,
  headers: Record<string, string>,
  options: WebSocket.ClientOptions = {},
): WebSocket {
  return new WebSocket(base + path, { headers, ...options });
}

function refusal(socket: WebSocket): Promise<string> {
  return new Promise((resolve) => {
    socket.once('error', (error: Error) => {
      resolve(error.message);
    });
  });
}

const GOOD = { Origin: ORIGIN, Cookie: `${COOKIE}=token` };
const STREAM = '/api/v1/console/stream';

describe('console stream upgrade rules', () => {
  it('answers 404 for any other path', async () => {
    scenario = { verified: true, sessionActive: true, permissions: ['orders.view'] };
    expect(await refusal(connect('/api/v1/other', GOOD))).toContain('404');
  });

  it('answers 403 without an Origin header', async () => {
    expect(await refusal(connect(STREAM, { Cookie: `${COOKIE}=token` }))).toContain('403');
  });

  it('answers 401 when the access token does not verify', async () => {
    scenario = { verified: false, sessionActive: true, permissions: ['orders.view'] };
    expect(await refusal(connect(STREAM, GOOD))).toContain('401');
  });

  it('answers 401 when the session or the staff membership is no longer active', async () => {
    scenario = { verified: true, sessionActive: false, permissions: ['orders.view'] };
    expect(await refusal(connect(STREAM, GOOD))).toContain('401');
  });

  it('answers 403 when the role lacks orders.view', async () => {
    scenario = { verified: true, sessionActive: true, permissions: ['reports.view'] };
    expect(await refusal(connect(STREAM, GOOD))).toContain('403');
  });

  it('answers 401 with no cookie at all', async () => {
    scenario = { verified: true, sessionActive: true, permissions: ['orders.view'] };
    expect(await refusal(connect(STREAM, { Origin: ORIGIN }))).toContain('401');
  });

  it('closes a console that stops answering pings', async () => {
    scenario = { verified: true, sessionActive: true, permissions: ['orders.view'] };
    const socket = connect(STREAM, GOOD);
    (socket as unknown as { pong: () => void }).pong = () => {};
    await new Promise<void>((resolve) => {
      socket.once('open', () => {
        resolve();
      });
    });
    const closed = new Promise<void>((resolve) => {
      socket.once('close', () => {
        resolve();
      });
    });
    await closed;
    expect(socket.readyState).toBe(WebSocket.CLOSED);
  });

  it('stops sending events to a closed console and ignores a console that is already gone', async () => {
    scenario = { verified: true, sessionActive: true, permissions: ['orders.view'] };
    const socket = connect(STREAM, GOOD);
    await new Promise<void>((resolve) => {
      socket.once('open', () => {
        resolve();
      });
    });
    socket.close();
    await new Promise<void>((resolve) => {
      socket.once('close', () => {
        resolve();
      });
    });
    expect(() => {
      hub.publish({ type: 'venue.status', data: {}, at: 'now' });
    }).not.toThrow();
  });
});

describe('console stream delivery and failures', () => {
  it('sends each event of the hub to an open console', async () => {
    scenario = { verified: true, sessionActive: true, permissions: ['orders.view'] };
    const socket = connect(STREAM, GOOD);
    await new Promise<void>((resolve) => {
      socket.once('open', () => {
        resolve();
      });
    });
    const received = new Promise<string>((resolve) => {
      socket.once('message', (raw: Buffer) => {
        resolve(raw.toString('utf8'));
      });
    });

    hub.publish({ type: 'order.created', data: { id: 1 }, at: 'now' });

    expect(JSON.parse(await received)).toEqual({
      type: 'order.created',
      data: { id: 1 },
      at: 'now',
    });
    socket.close();
  });

  it('answers 500 when the access check itself fails', async () => {
    scenario = { verified: true, sessionActive: true, permissions: ['orders.view'], broken: true };
    expect(await refusal(connect(STREAM, GOOD))).toContain('500');
  });
});
