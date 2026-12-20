import { createServer, type Server } from 'node:http';
import { createTokenVerifier } from '@barpraza/service-kit';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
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

const message = { type: 'venue.status', data: { paused: true }, at: '2026-12-05T10:00:00.000Z' };
const toVenue = (venueId: string): Delivery => ({ id: 'e1', venueId, kind: 'message', message });
const revoke = (deviceId: string | null): Delivery => ({ id: 'e2', venueId: VENUE, kind: 'revoke', deviceId });

describe('upgrade', () => {
  it.each([
    ['without a cookie', async () => null, ORIGIN, '401'],
    ['with a broken token', async () => 'nope', ORIGIN, '401'],
    ['with a token without a venue', async () => identity.sign({ venue_id: 1 }), ORIGIN, '401'],
    ['with an expired token', async () => identity.sign({}, -120), ORIGIN, '401'],
    ['from a foreign origin', async () => identity.sign(), 'https://evil.test', '403'],
    ['without an origin', async () => identity.sign(), null, '403'],
    ['without orders.view', async () => identity.sign({ permissions: [] }), ORIGIN, '403'],
    ['with permissions that are not a list', async () => identity.sign({ permissions: 'orders.view' }), ORIGIN, '403'],
  ])('is refused %s', async (_case, token, origin, status) => {
    await start();
    expect(await refusal(connect(base, await token(), origin))).toContain(status);
  });

  it('is refused for another path', async () => {
    await start();
    expect(await refusal(connect(base, await identity.sign(), ORIGIN, '/api/v1/other'))).toContain('404');
  });

  it('is refused for a revoked device', async () => {
    await start({ isRevoked: (id) => Promise.resolve(id === 'tablet') });
    expect(await refusal(connect(base, await identity.sign({ dev: 'tablet' })))).toContain('401');
    await opened(connect(base, await identity.sign({ dev: 'other' })));
  });

  it('answers 500 when the revocation check fails', async () => {
    await start({ isRevoked: () => Promise.reject(new Error('valkey is down')) });
    expect(await refusal(connect(base, await identity.sign({ dev: 'tablet' })))).toContain('500');
  });
});

const alert = (roles: string[]): Delivery => ({
  id: 'e3',
  venueId: VENUE,
  kind: 'message',
  roles,
  message: { type: 'alert.raised', data: { kind: 'late_order', order_id: 'o-1' }, at: message.at },
});

describe('alerts by role', () => {
  it('sends an alert only to the consoles whose role it names', async () => {
    await start();
    const kitchen = await opened(connect(base, await identity.sign({ role: 'kitchen' })));
    const floor = await opened(connect(base, await identity.sign({ role: 'floor' })));
    let leaked = false;
    floor.on('message', () => {
      leaked = true;
    });
    const got = nextMessage(kitchen);
    stream.deliver(alert(['kitchen', 'owner']));
    expect(await got).toEqual({ type: 'alert.raised', data: { kind: 'late_order', order_id: 'o-1' }, at: message.at });
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(leaked).toBe(false);
  });

  it('sends no alert to a console whose token has no role', async () => {
    await start();
    const noRole = await opened(connect(base, await identity.sign({ role: 7 })));
    let leaked = false;
    noRole.on('message', () => {
      leaked = true;
    });
    stream.deliver(alert(['owner']));
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(leaked).toBe(false);
  });

  it('still sends the other events to every console of the venue', async () => {
    await start();
    const floor = await opened(connect(base, await identity.sign({ role: 'floor' })));
    const got = nextMessage(floor);
    stream.deliver(toVenue(VENUE));
    expect(await got).toEqual(message);
  });
});

describe('delivery', () => {
  it('sends { type, data, at } only to the consoles of the venue', async () => {
    await start();
    const mine = await opened(connect(base, await identity.sign()));
    const theirs = await opened(connect(base, await identity.sign({ venue_id: 'another' })));
    let leaked = false;
    theirs.on('message', () => {
      leaked = true;
    });
    const got = nextMessage(mine);
    stream.deliver(toVenue(VENUE));
    expect(await got).toEqual(message);
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(leaked).toBe(false);
  });

  it('closes with 4401 the consoles of a revoked device and no others', async () => {
    await start();
    const tablet = await opened(connect(base, await identity.sign({ dev: 'tablet' })));
    const phone = await opened(connect(base, await identity.sign({ dev: 'phone' })));
    const laptop = await opened(connect(base, await identity.sign()));
    const code = closeCode(tablet);
    stream.deliver(revoke(null));
    stream.deliver(revoke('tablet'));
    expect(await code).toBe(4401);
    expect([phone.readyState, laptop.readyState]).toEqual([phone.OPEN, laptop.OPEN]);
  });

  it('answers a console that comes back with the time of its last message with a resync hint', async () => {
    await start();
    const socket = connect(base, await identity.sign(), ORIGIN, `${STREAM}?since=2026-12-05T10:00:00.000Z`);
    expect(await nextMessage(socket)).toMatchObject({ type: 'resync', data: {} });
  });

  it('sends no hint to a console that opens for the first time', async () => {
    await start();
    const socket = await opened(connect(base, await identity.sign()));
    const got = nextMessage(socket);
    stream.deliver(toVenue(VENUE));
    expect(await got).toEqual(message);
  });

  it('asks every console to resync', async () => {
    await start();
    const socket = await opened(connect(base, await identity.sign()));
    const got = nextMessage(socket);
    stream.resync();
    expect(await got).toMatchObject({ type: 'resync', data: {} });
  });

  it('drops a console that has too much waiting', async () => {
    await start({ maxBufferedBytes: -1 });
    const socket = await opened(connect(base, await identity.sign()));
    const code = closeCode(socket);
    stream.deliver(toVenue(VENUE));
    expect(await code).toBe(1006);
  });

  it('skips a console that is closing', async () => {
    await start();
    const socket = await opened(connect(base, await identity.sign({ dev: 'tablet' })));
    stream.deliver(revoke('tablet'));
    expect(() => stream.deliver(toVenue(VENUE))).not.toThrow();
    await closeCode(socket);
  });
});

describe('revoked sessions', () => {
  it('refuses the upgrade of a revoked session', async () => {
    await start({ isSessionRevoked: (id) => Promise.resolve(id === 'gone') });
    expect(await refusal(connect(base, await identity.sign({ sid: 'gone' })))).toContain('401');
    await opened(connect(base, await identity.sign({ sid: 'live' })));
  });

  it('closes an open console with 4401 once its session is ended', async () => {
    const ended = new Set<string>();
    await start({ revocationCheckMs: 20, isSessionRevoked: (id) => Promise.resolve(ended.has(id)) });
    const gone = await opened(connect(base, await identity.sign({ sid: 'gone' })));
    const live = await opened(connect(base, await identity.sign({ sid: 'live' })));
    const code = closeCode(gone);
    ended.add('gone');
    expect(await code).toBe(4401);
    expect(live.readyState).toBe(live.OPEN);
  });

  it('keeps consoles open and reports it when the check fails', async () => {
    let broken = false;
    const errors: unknown[] = [];
    await start({
      revocationCheckMs: 20,
      onError: (error) => errors.push(error),
      isSessionRevoked: () => (broken ? Promise.reject(new Error('down')) : Promise.resolve(false)),
    });
    const socket = await opened(connect(base, await identity.sign({ sid: 'live' })));
    broken = true;
    await new Promise((resolve) => setTimeout(resolve, 80));
    expect(errors.length).toBeGreaterThan(0);
    expect(socket.readyState).toBe(socket.OPEN);
  });
});

describe('heartbeat', () => {
  it('pings an open console', async () => {
    await start();
    const socket = await opened(connect(base, await identity.sign()));
    await new Promise<void>((resolve) => socket.once('ping', () => resolve()));
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(socket.readyState).toBe(socket.OPEN);
  });

  it('closes a console that stops answering', async () => {
    await start();
    const socket = connect(base, await identity.sign());
    (socket as unknown as { pong: () => void }).pong = () => {};
    await opened(socket);
    expect(await closeCode(socket)).toBe(1006);
  });

  it('closes with 4401 when the access token ends', async () => {
    await start();
    const socket = await opened(connect(base, await identity.sign({}, 1)));
    expect(await closeCode(socket)).toBe(4401);
  });

  it('terminates a console that sends an invalid frame', async () => {
    await start();
    const socket = await opened(connect(base, await identity.sign()));
    const code = closeCode(socket);
    (socket as unknown as { _socket: { write: (data: Buffer) => void } })._socket.write(Buffer.from([0xff, 0xff]));
    expect(await code).toBeGreaterThan(1000);
  });
});
