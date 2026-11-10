import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import type { Express } from 'express';
import { WebSocket, WebSocketServer } from 'ws';
import { parseCookies } from '../middleware/cookies.js';
import type { StaffAuthDeps } from '../middleware/require-staff.js';
import type { EventHub } from './event-hub.js';

export const CONSOLE_STREAM_PATH = '/api/v1/console/stream';

export interface ConsoleStreamDeps {
  accessCookieName: string;
  verifyAccess: StaffAuthDeps['verifyAccess'];
  isSessionAndStaffActive: StaffAuthDeps['isSessionAndStaffActive'];
  permissionsForRole: StaffAuthDeps['permissionsForRole'];
  allowedOrigins: ReadonlyArray<string>;
  hub: EventHub;
  heartbeatMs: number;
}

export interface ConsoleStream {
  onUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer): void;
  close(): void;
}

function reject(socket: Duplex, status: string): void {
  socket.write(`HTTP/1.1 ${status}\r\nConnection: close\r\n\r\n`);
  socket.destroy();
}

/**
 * Live feed for the bar console. The upgrade needs a staff access cookie with orders.view
 * and an allowed Origin. Each socket gets every event from the hub and is pinged on a
 * fixed interval; a socket that misses a pong is closed.
 */
export function createConsoleStream(deps: ConsoleStreamDeps): ConsoleStream {
  const wss = new WebSocketServer({ noServer: true });
  const alive = new Map<WebSocket, boolean>();

  const timer = setInterval(() => {
    for (const [socket, answered] of alive) {
      if (!answered) {
        socket.terminate();
        continue;
      }
      alive.set(socket, false);
      socket.ping();
    }
  }, deps.heartbeatMs);
  timer.unref();

  function register(socket: WebSocket): void {
    alive.set(socket, true);
    socket.on('pong', () => alive.set(socket, true));
    const off = deps.hub.subscribe((event) => {
      if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify(event));
    });
    socket.on('close', () => {
      off();
      alive.delete(socket);
    });
  }

  async function authorize(req: IncomingMessage): Promise<'ok' | '401' | '403'> {
    const origin = req.headers.origin;
    if (origin === undefined || !deps.allowedOrigins.includes(origin)) return '403';
    const token = parseCookies(req.headers.cookie).get(deps.accessCookieName);
    if (token === undefined || token === '') return '401';
    const claims = await deps.verifyAccess(token);
    if (!claims) return '401';
    if (!(await deps.isSessionAndStaffActive(claims.sid, claims.stf))) return '401';
    const permissions = await deps.permissionsForRole(claims.rol);
    return permissions.includes('orders.view') ? 'ok' : '403';
  }

  return {
    onUpgrade(req, socket, head) {
      const path = new URL(req.url ?? '/', 'http://localhost').pathname;
      if (path !== CONSOLE_STREAM_PATH) {
        reject(socket, '404 Not Found');
        return;
      }
      authorize(req).then(
        (result) => {
          if (result === '401') {
            reject(socket, '401 Unauthorized');
          } else if (result === '403') {
            reject(socket, '403 Forbidden');
          } else {
            wss.handleUpgrade(req, socket, head, register);
          }
        },
        () => {
          reject(socket, '500 Internal Server Error');
        },
      );
    },
    close() {
      clearInterval(timer);
      for (const socket of alive.keys()) socket.terminate();
      wss.close();
    },
  };
}

/** The stream the app was built with, for the HTTP server's upgrade handler. */
export function consoleStreamOf(app: Express): ConsoleStream {
  return app.get('consoleStream') as ConsoleStream;
}
