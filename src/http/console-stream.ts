import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import type { TokenVerifier } from '@barpraza/service-kit';
import { WebSocket, WebSocketServer } from 'ws';
import { resyncMessage, type ClientMessage, type Delivery } from '../domain/events.js';

export const CONSOLE_STREAM_PATH = '/api/v1/console/stream';
/** The close code a console gets when its session or device is no longer valid. */
export const SESSION_ENDED = 4401;
const ONE_MEGABYTE = 1024 * 1024;

export interface ConsoleStreamDeps {
  accessCookieName: string;
  verifier: TokenVerifier;
  isRevoked: (deviceId: string) => Promise<boolean>;
  allowedOrigins: ReadonlyArray<string>;
  heartbeatMs: number;
  /** A console with more than this waiting to be sent is dropped. Default 1 MB. */
  maxBufferedBytes?: number;
}

interface Session {
  venueId: string;
  deviceId: string | null;
  /** When the access token ends, in milliseconds. */
  endsAt: number;
}

interface Client extends Session {
  alive: boolean;
}

type Refusal = '401 Unauthorized' | '403 Forbidden' | '404 Not Found' | '500 Internal Server Error';

export interface ConsoleStream {
  onUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer): void;
  /** Hands one event to the consoles of its venue, or closes those of a revoked device. */
  deliver(delivery: Delivery): void;
  /** Tells every console to read its data again. */
  resync(): void;
  close(): void;
}

function reject(socket: Duplex, status: Refusal): void {
  socket.end(`HTTP/1.1 ${status}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
}

function readCookie(header: string | undefined, name: string): string | undefined {
  for (const part of (header ?? '').split(';')) {
    const [cookieName, ...value] = part.trim().split('=');
    if (cookieName === name) return value.join('=');
  }
  return undefined;
}

/** The session behind an upgrade request, or the answer that refuses it. */
async function authorize(deps: ConsoleStreamDeps, req: IncomingMessage): Promise<Session | Refusal> {
  const origin = req.headers.origin;
  if (origin === undefined || !deps.allowedOrigins.includes(origin)) return '403 Forbidden';
  const token = readCookie(req.headers.cookie, deps.accessCookieName);
  if (!token) return '401 Unauthorized';
  const claims = await deps.verifier.verify(token, 'staff').catch(() => null);
  const venueId = claims?.['venue_id'];
  if (!claims || typeof venueId !== 'string') return '401 Unauthorized';
  const deviceId = typeof claims['dev'] === 'string' ? claims['dev'] : null;
  if (deviceId !== null && (await deps.isRevoked(deviceId))) return '401 Unauthorized';
  const permissions = claims['permissions'];
  if (!Array.isArray(permissions) || !permissions.includes('orders.view')) return '403 Forbidden';
  return { venueId, deviceId, endsAt: Number(claims.exp) * 1000 };
}

/**
 * Live feed for the bar console. The upgrade needs an allowed Origin and a staff access cookie with
 * orders.view. Each console gets the events of its venue, is pinged on a fixed interval, and is closed
 * with 4401 when its device is revoked or its access token ends.
 */
export function createConsoleStream(deps: ConsoleStreamDeps): ConsoleStream {
  const wss = new WebSocketServer({ noServer: true });
  const clients = new Map<WebSocket, Client>();
  const limit = deps.maxBufferedBytes ?? ONE_MEGABYTE;

  const timer = setInterval(() => {
    for (const [socket, client] of clients) {
      if (Date.now() >= client.endsAt) {
        socket.close(SESSION_ENDED, 'session ended');
      } else if (!client.alive) {
        socket.terminate();
      } else {
        client.alive = false;
        socket.ping();
      }
    }
  }, deps.heartbeatMs);
  timer.unref();

  function register(socket: WebSocket, session: Session): void {
    const client: Client = { ...session, alive: true };
    clients.set(socket, client);
    socket.on('pong', () => {
      client.alive = true;
    });
    socket.on('error', () => socket.terminate());
    socket.on('close', () => clients.delete(socket));
  }

  function send(socket: WebSocket, message: ClientMessage): void {
    if (socket.readyState !== WebSocket.OPEN) return;
    if (socket.bufferedAmount > limit) {
      socket.terminate();
      return;
    }
    socket.send(JSON.stringify(message));
  }

  return {
    onUpgrade(req, socket, head) {
      const path = new URL(String(req.url), 'http://localhost').pathname;
      if (path !== CONSOLE_STREAM_PATH) {
        reject(socket, '404 Not Found');
        return;
      }
      authorize(deps, req).then(
        (result) => {
          if (typeof result === 'string') reject(socket, result);
          else wss.handleUpgrade(req, socket, head, (ws) => register(ws, result));
        },
        () => reject(socket, '500 Internal Server Error'),
      );
    },
    deliver(delivery) {
      for (const [socket, client] of clients) {
        if (client.venueId !== delivery.venueId) continue;
        if (delivery.kind === 'message') send(socket, delivery.message);
        else if (client.deviceId !== null && client.deviceId === delivery.deviceId) {
          socket.close(SESSION_ENDED, 'session ended');
        }
      }
    },
    resync() {
      for (const socket of clients.keys()) send(socket, resyncMessage(new Date()));
    },
    close() {
      clearInterval(timer);
      for (const socket of clients.keys()) socket.terminate();
      wss.close();
    },
  };
}
