import type { Broker } from '@barpraza/service-kit';
import { CONSUMED, readEvent, type Delivery } from '../domain/events.js';
import type { SharedState } from '../infrastructure/shared-state.js';

type ConfirmChannel = Awaited<ReturnType<Broker['confirmChannel']>>;
type Message = Parameters<ConfirmChannel['ack']>[0];

export const QUEUE = 'realtime.events';
const DEAD_LETTERS = `${QUEUE}.dlq`;

export interface ConsumerDeps {
  broker: Broker;
  state: Pick<SharedState, 'firstTime' | 'forget' | 'publish'>;
  /** Called when the subscription comes back after being lost: events may have been missed. */
  onResubscribe: () => void;
  onError: (error: unknown) => void;
  /** Wait before subscribing again, or before giving a failed event back. Default 1 s. */
  retryMs?: number;
}

async function handle(deps: ConsumerDeps, channel: ConfirmChannel, raw: Message, retryMs: number): Promise<void> {
  let delivery: Delivery;
  try {
    delivery = readEvent(raw.content);
  } catch (error) {
    deps.onError(error);
    channel.publish('bp.dlq', DEAD_LETTERS, raw.content, { persistent: true });
    await channel.waitForConfirms();
    channel.ack(raw);
    return;
  }
  try {
    if (await deps.state.firstTime(delivery.id)) await deps.state.publish(delivery);
    channel.ack(raw);
  } catch (error) {
    deps.onError(error);
    await deps.state.forget(delivery.id).catch(deps.onError);
    await new Promise((resolve) => setTimeout(resolve, retryMs));
    channel.nack(raw);
  }
}

async function subscribe(deps: ConsumerDeps, retryMs: number): Promise<ConfirmChannel> {
  const channel = await deps.broker.confirmChannel();
  await channel.assertQueue(QUEUE, { durable: true, arguments: { 'x-queue-type': 'quorum' } });
  await channel.assertQueue(DEAD_LETTERS, { durable: true });
  await channel.bindQueue(DEAD_LETTERS, 'bp.dlq', DEAD_LETTERS);
  for (const type of CONSUMED) await channel.bindQueue(QUEUE, 'bp.events', type);
  await channel.prefetch(10);
  await channel.consume(QUEUE, (raw) => {
    /** A null message means the broker cancelled the consumer: closing the channel subscribes again. */
    if (raw === null) void channel.close();
    else void handle(deps, channel, raw, retryMs).catch(deps.onError);
  });
  return channel;
}

/**
 * Consumes realtime.events (shared by all instances) with dedupe in Valkey instead of an inbox table.
 * After a broker restart it subscribes again. Resolves once the first subscription is ready.
 */
export async function startConsumer(deps: ConsumerDeps): Promise<{ stop(): Promise<void> }> {
  let stopped = false;
  let current: ConfirmChannel | undefined;
  let subscriptions = 0;
  const retryMs = deps.retryMs ?? 1000;

  async function keepSubscribed(onReady: () => void): Promise<void> {
    while (!stopped) {
      try {
        const channel = await subscribe(deps, retryMs);
        current = channel;
        if (subscriptions > 0) deps.onResubscribe();
        subscriptions += 1;
        onReady();
        await new Promise<void>((resolve) => {
          if (stopped) resolve();
          channel.once('close', resolve);
        });
      } catch (error) {
        deps.onError(error);
      }
      if (!stopped) await new Promise((resolve) => setTimeout(resolve, retryMs));
    }
  }

  let loop: Promise<void> = Promise.resolve();
  await new Promise<void>((ready) => {
    loop = keepSubscribed(ready);
  });

  return {
    async stop() {
      stopped = true;
      await current?.close().catch(() => undefined);
      await loop;
    },
  };
}
