import { createServer, type Server } from 'node:http';
import { createTokenVerifier } from '@barpraza/service-kit';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import type WebSocket from 'ws';
import type { Delivery } from '../src/domain/events.js';
import { createConsoleStream, type ConsoleStream, type ConsoleStreamDeps } from '../src/http/console-stream.js';
import {
  closeCode,
  connect,
  COOKIE,
  ISSUER,
  listen,
  nextMessage,
  opened,
  ORIGIN,
  refusal,
  startIdentity,
  STREAM,
  VENUE,
} from './helpers.js';

const AT = '2026-12-22T10:00:00.000Z';
const TV = { role: 'display', permissions: ['display.view'], dev: 'tv' };
const ORDER = { order_id: 'o-1', number: '41', customer_name: 'Ana', status: 'ready' };
const STATUS_CHANGED = { type: 'order.status_changed', data: {}, at: AT };

let identity: Awaited<ReturnType<typeof startIdentity>>;
let server: Server;
let stream: ConsoleStream;
let base: string;

beforeAll(async () => {
  identity = await startIdentity();
});
afterAll(async () => {
  await identity.close();
});
afterEach(async () => {
  stream.close();
  await new Promise<void>((resolve) => server.close(() => resolve()));
});

async function start(overrides: Partial<ConsoleStreamDeps> = {}): Promise<void> {
  stream = createConsoleStream({
    accessCookieName: COOKIE,
    verifier: createTokenVerifier({ jwksUrl: identity.url, issuer: ISSUER }),
    isRevoked: () => Promise.resolve(false),
    isSessionRevoked: () => Promise.resolve(false),
    allowedOrigins: [ORIGIN],
    heartbeatMs: 40,
    ...overrides,
  });
  server = createServer();
  server.on('upgrade', (req, socket, head) => stream.onUpgrade(req, socket, head));
  base = await listen(server);
}

const openTv = async (claims: Record<string, unknown> = {}): Promise<WebSocket> =>
  opened(connect(base, await identity.sign({ ...TV, ...claims })));

const event = (type: string, extra: { venueId?: string; roles?: string[] } = {}): Delivery =>
  ({ id: 'e1', venueId: VENUE, kind: 'message', message: { type, data: ORDER, at: AT }, ...extra }) as Delivery;

describe('the upgrade of a display', () => {
  it('is accepted with display.view alone', async () => {
    await start();
    const tv = await openTv();
    expect(tv.readyState).toBe(tv.OPEN);
  });

  it('is refused with another permission', async () => {
    await start();
    const token = await identity.sign({ ...TV, permissions: ['menu.view'] });
    expect(await refusal(connect(base, token))).toContain('403');
  });

  it('is refused once its device is revoked', async () => {
    await start({ isRevoked: (id) => Promise.resolve(id === 'tv') });
    expect(await refusal(connect(base, await identity.sign(TV)))).toContain('401');
  });

  it('is refused from a foreign origin', async () => {
    await start();
    expect(await refusal(connect(base, await identity.sign(TV), 'https://evil.test'))).toContain('403');
  });
});

describe('what a display receives', () => {
  it('gets a status change without any order data', async () => {
    await start();
    const got = nextMessage(await openTv());
    stream.deliver(event('order.status_changed'));
    expect(await got).toEqual(STATUS_CHANGED);
  });

  it.each([
    'order.created',
    'order.items_sent',
    'alert.raised',
    'venue.status',
    'menu.availability',
    'print.failed',
    'table.called',
  ])('never gets %s', async (type) => {
    await start();
    const got = nextMessage(await openTv());
    stream.deliver(event(type));
    stream.deliver(event('order.status_changed'));
    expect(await got).toEqual(STATUS_CHANGED);
  });

  it('never gets an alert, even one that names its role', async () => {
    await start();
    const got = nextMessage(await openTv());
    stream.deliver(event('alert.raised', { roles: ['display'] }));
    stream.deliver(event('order.status_changed'));
    expect(await got).toEqual(STATUS_CHANGED);
  });

  it('gets nothing of another venue', async () => {
    await start();
    const got = nextMessage(await openTv());
    stream.deliver(event('order.status_changed', { venueId: 'another' }));
    stream.resync();
    expect(await got).toMatchObject({ type: 'resync', data: {} });
  });

  it('is told to resync when it comes back', async () => {
    await start();
    const socket = connect(base, await identity.sign(TV), ORIGIN, `${STREAM}?since=${AT}`);
    expect(await nextMessage(socket)).toMatchObject({ type: 'resync', data: {} });
  });
});

describe('the end of a display', () => {
  it('is closed with 4401 when its device is revoked, and other displays stay', async () => {
    await start();
    const tv = await openTv();
    const other = await openTv({ dev: 'other-tv' });
    const code = closeCode(tv);
    stream.deliver({ id: 'e2', venueId: VENUE, kind: 'revoke', deviceId: 'tv' });
    expect(await code).toBe(4401);
    expect(other.readyState).toBe(other.OPEN);
  });

  it('is closed with 4401 when its access token ends', async () => {
    await start();
    const token = await identity.sign(TV, 1);
    expect(await closeCode(await opened(connect(base, token)))).toBe(4401);
  });
});

describe('consoles next to a display', () => {
  it('still get the whole status change', async () => {
    await start();
    const got = nextMessage(await opened(connect(base, await identity.sign())));
    stream.deliver(event('order.status_changed'));
    expect(await got).toEqual({ type: 'order.status_changed', data: ORDER, at: AT });
  });

  it('get everything when they hold both permissions', async () => {
    await start();
    const token = await identity.sign({ permissions: ['orders.view', 'display.view'] });
    const got = nextMessage(await opened(connect(base, token)));
    stream.deliver(event('order.created'));
    expect(await got).toEqual({ type: 'order.created', data: ORDER, at: AT });
  });
});
