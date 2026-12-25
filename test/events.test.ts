import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { readEvent } from '../src/domain/events.js';
import { envelope } from './helpers.js';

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

  it('reads the lines sent to the kitchen without the ticket the printer needs', () => {
    const data = { order_id: 'o-1', item_ids: ['i-1'], station: 'kitchen' };
    const event = envelope('order.items_sent', {
      ...data,
      ticket: {
        number: '12',
        channel: 'table',
        table_label: '4',
        items: [{ id: 'i-1', name: 'Pulpo á feira', qty: 2, note: null }],
      },
    });
    expect(readEvent(Buffer.from(JSON.stringify(event)))).toEqual({
      id: event.id,
      venueId: event.venue_id,
      kind: 'message',
      message: { type: 'order.items_sent', data, at: event.occurred_at },
    });
  });

  it('reads the lines sent to the kitchen with modifiers, and forwards none of them', () => {
    const data = { order_id: 'o-1', item_ids: ['i-1'], station: 'kitchen' };
    const event = envelope('order.items_sent', {
      ...data,
      ticket: {
        number: '12',
        channel: 'table',
        table_label: '4',
        items: [{ id: 'i-1', name: 'Hamburguesa', qty: 1, note: null, modifiers: ['Muy hecha', 'Queso'] }],
      },
    });
    expect(readEvent(Buffer.from(JSON.stringify(event)))).toEqual({
      id: event.id,
      venueId: event.venue_id,
      kind: 'message',
      message: { type: 'order.items_sent', data, at: event.occurred_at },
    });
  });

  it('reads a failed print as a message for every role, with all its data', () => {
    const data = {
      job_id: 'j-1',
      printer_id: 'p-1',
      error: 'paper_out',
      printer_name: 'Cocina',
      pending_jobs: 2,
    };
    const event = envelope('print.failed', data);
    expect(readEvent(Buffer.from(JSON.stringify(event)))).toEqual({
      id: event.id,
      venueId: event.venue_id,
      kind: 'message',
      message: { type: 'print.failed', data, at: event.occurred_at },
    });
  });

  it.each(['waiter', 'bill'])('reads a table that calls for the %s as a message for every role', (kind) => {
    const data = { table_id: '44444444-4444-4444-8444-444444444444', table_label: '4', kind };
    const event = envelope('table.called', data);
    expect(readEvent(Buffer.from(JSON.stringify(event)))).toEqual({
      id: event.id,
      venueId: event.venue_id,
      kind: 'message',
      message: { type: 'table.called', data, at: event.occurred_at },
    });
  });

  it.each([
    ['an unknown kind', { kind: 'manager' }],
    ['no label', { table_label: undefined }],
    ['more than the contract says', { customer_name: 'Ana' }],
  ])('refuses a table call with %s', (_name, change) => {
    const data = { table_id: '44444444-4444-4444-8444-444444444444', table_label: '4', kind: 'waiter', ...change };
    expect(() => readEvent(Buffer.from(JSON.stringify(envelope('table.called', data))))).toThrow();
  });
});
