import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { readEvent } from '../src/domain/events.js';

describe('readEvent', () => {
  it('reads a low rating alert as a message for the owner, without the role list', () => {
    const event = {
      id: randomUUID(),
      type: 'alert.raised',
      occurred_at: '2026-12-21T12:00:00.000Z',
      producer: 'notify',
      venue_id: 'venue-1',
      data: { kind: 'low_rating', roles: ['owner'], order_id: 'o-1', number: 44, rating: 2 },
    };
    expect(readEvent(Buffer.from(JSON.stringify(event)))).toEqual({
      id: event.id,
      venueId: 'venue-1',
      kind: 'message',
      roles: ['owner'],
      message: {
        type: 'alert.raised',
        data: { kind: 'low_rating', order_id: 'o-1', number: 44, rating: 2 },
        at: '2026-12-21T12:00:00.000Z',
      },
    });
  });
});
