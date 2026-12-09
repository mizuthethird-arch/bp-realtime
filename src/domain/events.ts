import { eventSchemas } from '@barpraza/contracts';
import { z } from 'zod';

/** The events realtime consumes. All but device.revoked are forwarded to the consoles. */
export const CONSUMED = [
  'venue.status',
  'device.revoked',
  'menu.availability',
  'order.created',
  'order.status_changed',
  'order.items_sent',
] as const;

export interface ClientMessage {
  type: string;
  data: unknown;
  at: string;
}

/** What one event means for the open consoles of a venue. */
export type Delivery =
  | { id: string; venueId: string; kind: 'message'; message: ClientMessage }
  | { id: string; venueId: string; kind: 'revoke'; deviceId: string | null };

const typeOnly = z.looseObject({ type: z.enum(CONSUMED) });

/** Checks an event against its contract. Throws for anything realtime does not consume. */
export function readEvent(content: Buffer): Delivery {
  const body: unknown = JSON.parse(content.toString('utf8'));
  const { type } = typeOnly.parse(body);
  const event = eventSchemas[type].parse(body);
  const base = { id: event.id, venueId: event.venue_id };
  if (event.type === 'device.revoked') return { ...base, kind: 'revoke', deviceId: event.data.device_id };
  const data = event.type === 'order.created' ? { ...event.data, sound_cue: event.data.channel === 'app' } : event.data;
  return { ...base, kind: 'message', message: { type: event.type, data, at: event.occurred_at } };
}

export function resyncMessage(at: Date): ClientMessage {
  return { type: 'resync', data: {}, at: at.toISOString() };
}
