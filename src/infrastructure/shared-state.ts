import type { Redis } from 'ioredis';
import type { Delivery } from '../domain/events.js';

const DAY_SECONDS = 24 * 60 * 60;
const CHANNEL = 'rt:';

/**
 * The state every realtime instance shares in Valkey: which events were handled, which devices were
 * revoked, and one channel per venue (rt:<venue_id>) that carries each event to all instances.
 */
export function createSharedState(commands: Redis, subscriber: Redis) {
  return {
    /** Remembers the event id for 24 h. False when it was already handled. */
    async firstTime(eventId: string): Promise<boolean> {
      return (await commands.set(`rt:seen:${eventId}`, '1', 'EX', DAY_SECONDS, 'NX')) === 'OK';
    },
    async forget(eventId: string): Promise<void> {
      await commands.del(`rt:seen:${eventId}`);
    },
    async publish(delivery: Delivery): Promise<void> {
      if (delivery.kind === 'revoke' && delivery.deviceId !== null) {
        await commands.set(`rt:revoked:${delivery.deviceId}`, '1', 'EX', DAY_SECONDS);
      }
      await commands.publish(`${CHANNEL}${delivery.venueId}`, JSON.stringify(delivery));
    },
    async isRevoked(deviceId: string): Promise<boolean> {
      return (await commands.exists(`rt:revoked:${deviceId}`)) === 1;
    },
    async subscribe(onDelivery: (delivery: Delivery) => void): Promise<void> {
      subscriber.on('pmessage', (_pattern, _channel, text) => {
        onDelivery(JSON.parse(text) as Delivery);
      });
      await subscriber.psubscribe(`${CHANNEL}*`);
    },
  };
}

export type SharedState = ReturnType<typeof createSharedState>;
