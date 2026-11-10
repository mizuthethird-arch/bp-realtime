import { describe, expect, it, vi } from 'vitest';
import { createEventHub } from '../../src/realtime/event-hub.js';

describe('createEventHub', () => {
  it('delivers each event to every subscriber', () => {
    const hub = createEventHub();
    const a = vi.fn();
    const b = vi.fn();
    hub.subscribe(a);
    hub.subscribe(b);

    hub.publish({ type: 'venue.status', data: { paused: true }, at: '2026-11-10T12:00:00+01:00' });

    expect(a).toHaveBeenCalledWith({
      type: 'venue.status',
      data: { paused: true },
      at: '2026-11-10T12:00:00+01:00',
    });
    expect(b).toHaveBeenCalledOnce();
  });

  it('stops delivering after unsubscribe', () => {
    const hub = createEventHub();
    const listener = vi.fn();
    const off = hub.subscribe(listener);
    off();

    hub.publish({ type: 'venue.status', data: {}, at: 'x' });

    expect(listener).not.toHaveBeenCalled();
  });

  it('keeps delivering to the others when one listener throws', () => {
    const hub = createEventHub();
    const survivor = vi.fn();
    hub.subscribe(() => {
      throw new Error('socket closed');
    });
    hub.subscribe(survivor);

    hub.publish({ type: 'venue.status', data: {}, at: 'x' });

    expect(survivor).toHaveBeenCalledOnce();
  });
});
