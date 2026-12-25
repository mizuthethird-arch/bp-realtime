import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { randomUUID } from 'node:crypto';
import { exportJWK, generateKeyPair, SignJWT } from 'jose';
import WebSocket from 'ws';

export const ORIGIN = 'https://bp.localhost';
export const VENUE = '11111111-1111-1111-1111-111111111111';
export const ISSUER = 'https://identity.test';
export const STREAM = '/api/v1/console/stream';
export const COOKIE = '__Host-bp_s_at';

/** A local JWKS server that signs staff tokens shaped like the ones identity issues. */
export async function startIdentity() {
  const { privateKey, publicKey } = await generateKeyPair('ES256');
  const jwk = { ...(await exportJWK(publicKey)), kid: 'k1', alg: 'ES256', use: 'sig' };
  const server = createServer((_req, res) => {
    res.setHeader('content-type', 'application/json');
    res.end(JSON.stringify({ keys: [jwk] }));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`,
    sign: (claims: Record<string, unknown> = {}, expiresIn = 600) =>
      new SignJWT({ venue_id: VENUE, permissions: ['orders.view'], ...claims })
        .setProtectedHeader({ alg: 'ES256', kid: 'k1' })
        .setIssuer(ISSUER)
        .setAudience('staff')
        .setSubject('user-1')
        .setExpirationTime(Math.floor(Date.now() / 1000) + expiresIn)
        .sign(privateKey),
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
}

const PRODUCERS: Record<string, string> = {
  'venue.status': 'venue',
  'device.revoked': 'identity',
  'menu.availability': 'catalog',
  'order.created': 'ordering',
  'order.status_changed': 'ordering',
  'order.items_sent': 'ordering',
  'table.called': 'ordering',
  'alert.raised': 'notify',
  'print.failed': 'hardware',
};

export function envelope(type: string, data: object, venueId = VENUE) {
  return {
    id: randomUUID(),
    type,
    occurred_at: new Date().toISOString(),
    producer: PRODUCERS[type],
    venue_id: venueId,
    data,
  };
}

export const pauseEvent = (venueId = VENUE) =>
  envelope('venue.status', { venue_id: venueId, accepting_orders: false, paused_until: null, reason: null }, venueId);

export const revokeEvent = (deviceId: string | null) =>
  envelope('device.revoked', { device_id: deviceId, venue_id: VENUE, revoked_by: null });

export function connect(base: string, token: string | null, origin: string | null = ORIGIN, path = STREAM): WebSocket {
  const headers: Record<string, string> = {};
  if (origin !== null) headers['Origin'] = origin;
  if (token !== null) headers['Cookie'] = `other=1; ${COOKIE}=${token}`;
  return new WebSocket(base + path, { headers });
}

export function opened(socket: WebSocket): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    socket.once('open', () => resolve(socket));
    socket.once('error', reject);
  });
}

export function refusal(socket: WebSocket): Promise<string> {
  return new Promise((resolve) => socket.once('error', (error) => resolve(error.message)));
}

export function nextMessage(socket: WebSocket): Promise<{ type: string; data: unknown; at: string }> {
  return new Promise((resolve) => socket.once('message', (raw: Buffer) => resolve(JSON.parse(raw.toString()))));
}

export function closeCode(socket: WebSocket): Promise<number> {
  return new Promise((resolve) => socket.once('close', (code) => resolve(code)));
}

export async function listen(server: import('node:http').Server): Promise<string> {
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return `ws://127.0.0.1:${String((server.address() as AddressInfo).port)}`;
}
