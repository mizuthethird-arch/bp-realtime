export type RealtimeEventType =
  'order.created' | 'order.status_changed' | 'menu.availability' | 'venue.status';

export interface RealtimeEvent {
  type: RealtimeEventType;
  data: unknown;
  at: string;
}

export type RealtimeListener = (event: RealtimeEvent) => void;

export interface EventHub {
  subscribe(listener: RealtimeListener): () => void;
  publish(event: RealtimeEvent): void;
}

export interface EventHubOptions {
  /** Called when a listener throws. The other listeners still receive the event. */
  onError?: (error: unknown) => void;
}

/** In-process fan-out to the open consoles. Redis pub/sub replaces this when there are several processes. */
export function createEventHub(options: EventHubOptions = {}): EventHub {
  const listeners = new Set<RealtimeListener>();
  return {
    subscribe(listener) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    publish(event) {
      for (const listener of [...listeners]) {
        try {
          listener(event);
        } catch (error) {
          options.onError?.(error);
        }
      }
    },
  };
}
