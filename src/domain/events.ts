import { eventSchemas } from '@barpraza/contracts';
import { z } from 'zod';

/** The events realtime consumes. All but device.revoked are forwarded to the consoles; alert.raised only to the roles it names. */
export const CONSUMED = [
  'venue.status',
  'device.revoked',
  'menu.availability',
  'order.created',
  'order.status_changed',
  'order.items_sent',
  'alert.raised',
  'print.failed',
  'table.called',
] as const;

export interface ClientMessage {
  type: string;
  data: unknown;
  at: string;
}

/** What one event means for the open consoles of a venue. */
export type Delivery =
  | { id: string; venueId: string; kind: 'message'; message: ClientMessage; roles?: string[] }
  | { id: string; venueId: string; kind: 'revoke'; deviceId: string | null };

const typeOnly = z.looseObject({ type: z.enum(CONSUMED) });

/** Checks an event against its contract. Throws for anything realtime does not consume. */
export function readEvent(content: Buffer): Delivery {
  const body: unknown = JSON.parse(content.toString('utf8'));
  const { type } = typeOnly.parse(body);
  const event = eventSchemas[type].parse(body);
  const base = { id: event.id, venueId: event.venue_id };
  if (event.type === 'device.revoked') return { ...base, kind: 'revoke', deviceId: event.data.device_id };
  if (event.type === 'alert.raised') {
    const { roles, ...data } = event.data;
    return { ...base, kind: 'message', roles, message: { type: event.type, data, at: event.occurred_at } };
  }
  if (event.type === 'order.items_sent') {
    const { order_id, item_ids, station } = event.data;
    return {
      ...base,
      kind: 'message',
      message: { type: event.type, data: { order_id, item_ids, station }, at: event.occurred_at },
    };
  }
  const data = event.type === 'order.created' ? forConsole(event.data) : event.data;
  return { ...base, kind: 'message', message: { type: event.type, data, at: event.occurred_at } };
}

/** The order.created data a console shows: no customer email, phone or id and no promotion, plus the sound cue for app and table orders. */
function forConsole<
  T extends {
    channel: string;
    customer_email?: unknown;
    customer_phone?: unknown;
    customer_id?: unknown;
    promotion_id?: unknown;
    discount_cents?: unknown;
  },
>(data: T) {
  const shown = { ...data, sound_cue: data.channel === 'app' || data.channel === 'table' };
  delete shown.customer_email;
  delete shown.customer_phone;
  delete shown.customer_id;
  delete shown.promotion_id;
  delete shown.discount_cents;
  return shown;
}

export function resyncMessage(at: Date): ClientMessage {
  return { type: 'resync', data: {}, at: at.toISOString() };
}
