import { createBroker, createLogger, createSessionDenylist, type Broker } from '@barpraza/service-kit';
import { startRabbit, type RabbitHandle } from '@barpraza/testing';
import { Redis } from 'ioredis';
import request from 'supertest';
import { GenericContainer, Wait, type StartedTestContainer } from 'testcontainers';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { startConsumer } from '../src/application/consumer.js';
import { loadRealtimeConfig } from '../src/config.js';
import { createSharedState } from '../src/infrastructure/shared-state.js';
import { startRealtime, type Realtime } from '../src/realtime.js';
import {
  closeCode,
  connect,
  envelope,
  ISSUER,
  listen,
  nextMessage,
  opened,
  ORIGIN,
  pauseEvent,
  refusal,
  revokeEvent,
  startIdentity,
} from './helpers.js';

let rabbit: RabbitHandle;
let valkey: StartedTestContainer;
let identity: Awaited<ReturnType<typeof startIdentity>>;
let brokers: Broker[];
let instances: Realtime[];
let bases: string[];

const logger = createLogger('silent');
let settings: Record<string, string>;
const config = () => loadRealtimeConfig(settings);

beforeAll(async () => {
  rabbit = await startRabbit();
  valkey = await new GenericContainer('valkey/valkey:8')
    .withExposedPorts(6379)
    .withWaitStrategy(Wait.forLogMessage('Ready to accept connections'))
    .start();
  identity = await startIdentity();
  settings = {
    RABBITMQ_URL: rabbit.url,
    VALKEY_URL: `redis://${valkey.getHost()}:${String(valkey.getMappedPort(6379))}`,
    JWKS_URL: identity.url,
    JWT_ISSUER: ISSUER,
    CSRF_ALLOWED_ORIGINS: `${ORIGIN}, https://other.test`,
  };
  brokers = [0, 1].map(() => createBroker(rabbit.url, { declareExchanges: true }));
  instances = [];
  for (const broker of brokers) instances.push(await startRealtime(config(), logger, { broker }));
  bases = [];
  for (const instance of instances) bases.push(await listen(instance.server));
});

afterAll(async () => {
  for (const instance of instances) {
    instance.server.close();
    await instance.stop();
  }
  await identity.close();
  await valkey.stop();
  await rabbit.stop();
});

const both = async (claims: Record<string, unknown> = {}) =>
  Promise.all(bases.map(async (base) => opened(connect(base, await identity.sign(claims)))));

describe('two realtime instances', () => {
  it('both deliver a pause within 1 s', async () => {
    const sockets = await both();
    const messages = sockets.map(nextMessage);
    const event = pauseEvent();
    const sentAt = Date.now();
    await rabbit.publish('venue.status', event);
    for (const message of await Promise.all(messages)) {
      expect(message).toEqual({ type: 'venue.status', data: event.data, at: event.occurred_at });
    }
    expect(Date.now() - sentAt).toBeLessThan(1000);
    sockets.forEach((socket) => socket.close());
  });

  it('delivers a new app or table order within 1 s with a sound cue, and a bar order without one', async () => {
    const [socket] = await both();
    const seen: Array<{ type: string; data: Record<string, unknown> }> = [];
    socket?.on('message', (raw: Buffer) => seen.push(JSON.parse(raw.toString()) as (typeof seen)[number]));
    const order = (channel: string) =>
      envelope('order.created', {
        order_id: `o-${channel}`,
        number: 7,
        channel,
        total_cents: 900,
        pickup_at: '2026-12-05T10:30:00.000Z',
      });
    const sentAt = Date.now();
    await rabbit.publish('order.created', order('app'));
    await vi.waitFor(() => expect(seen).toHaveLength(1));
    expect(Date.now() - sentAt).toBeLessThan(1000);
    await rabbit.publish('order.created', order('table'));
    await vi.waitFor(() => expect(seen).toHaveLength(2));
    await rabbit.publish('order.created', order('bar'));
    await rabbit.publish(
      'order.status_changed',
      envelope('order.status_changed', { order_id: 'o-app', from: 'new', to: 'preparing', actor_kind: 'staff' }),
    );
    await vi.waitFor(() => expect(seen).toHaveLength(4));
    expect(seen.map((message) => [message.type, message.data['sound_cue']])).toEqual([
      ['order.created', true],
      ['order.created', true],
      ['order.created', false],
      ['order.status_changed', undefined],
    ]);
    socket?.close();
  });

  it('forwards an order.created with customer and lines but never the contact details', async () => {
    const [socket] = await both();
    const seen: { type: string; data: Record<string, unknown> }[] = [];
    socket?.on('message', (raw: Buffer) => seen.push(JSON.parse(raw.toString()) as (typeof seen)[number]));
    await rabbit.publish(
      'order.created',
      envelope('order.created', {
        order_id: 'o-full',
        number: 8,
        channel: 'app',
        total_cents: 1300,
        pickup_at: '2026-12-05T10:30:00.000Z',
        customer_id: 'c-1',
        customer_name: 'Ana',
        customer_email: 'ana@example.com',
        customer_phone: '+34600111222',
        items: [{ variant_id: 'v', name: 'Bocadillo', qty: 2 }],
        locale: 'gl',
      }),
    );
    await vi.waitFor(() => expect(seen).toHaveLength(1));
    expect(seen[0]?.data).toMatchObject({
      order_id: 'o-full',
      customer_name: 'Ana',
      items: [{ name: 'Bocadillo', qty: 2 }],
    });
    expect(seen[0]?.data).not.toHaveProperty('customer_email');
    expect(seen[0]?.data).not.toHaveProperty('customer_phone');
    expect(seen[0]?.data).not.toHaveProperty('customer_id');
    socket?.close();
  });

  it('forwards an order.created with a promotion but never the promotion fields', async () => {
    const [socket] = await both();
    const seen: { type: string; data: Record<string, unknown> }[] = [];
    socket?.on('message', (raw: Buffer) => seen.push(JSON.parse(raw.toString()) as (typeof seen)[number]));
    await rabbit.publish(
      'order.created',
      envelope('order.created', {
        order_id: 'o-promo',
        number: 9,
        channel: 'app',
        total_cents: 1100,
        pickup_at: '2026-12-05T10:30:00.000Z',
        promotion_id: 'promo-1',
        discount_cents: 200,
      }),
    );
    await vi.waitFor(() => expect(seen).toHaveLength(1));
    expect(seen[0]).toMatchObject({ type: 'order.created', data: { order_id: 'o-promo', total_cents: 1100 } });
    expect(seen[0]?.data).not.toHaveProperty('promotion_id');
    expect(seen[0]?.data).not.toHaveProperty('discount_cents');
    socket?.close();
  });

  it('delivers alert.raised only to the roles it names, without the role list', async () => {
    const kitchen = connect(String(bases[0]), await identity.sign({ role: 'kitchen' }));
    const floor = connect(String(bases[1]), await identity.sign({ role: 'floor' }));
    await Promise.all([opened(kitchen), opened(floor)]);
    const seen: Array<{ type: string; data: Record<string, unknown> }> = [];
    kitchen.on('message', (raw: Buffer) => seen.push(JSON.parse(raw.toString())));
    let floorSaw = false;
    floor.on('message', () => {
      floorSaw = true;
    });
    await rabbit.publish(
      'alert.raised',
      envelope('alert.raised', { kind: 'late_order', roles: ['kitchen'], order_id: 'o-9', number: 12, minutes: 11 }),
    );
    await vi.waitFor(() => expect(seen).toHaveLength(1));
    expect(seen[0]).toMatchObject({
      type: 'alert.raised',
      data: { kind: 'late_order', order_id: 'o-9', number: 12, minutes: 11 },
    });
    expect(seen[0]?.data).not.toHaveProperty('roles');
    expect(floorSaw).toBe(false);
    kitchen.close();
    floor.close();
  });

  it('delivers a failed print to both consoles, whatever their role', async () => {
    const sockets = [
      connect(String(bases[0]), await identity.sign({ role: 'kitchen' })),
      connect(String(bases[1]), await identity.sign({ role: 'floor' })),
    ];
    await Promise.all(sockets.map(opened));
    const messages = sockets.map(nextMessage);
    const event = envelope('print.failed', {
      job_id: 'j-1',
      printer_id: 'p-1',
      error: 'printer_offline',
      printer_name: 'Cocina',
      pending_jobs: 2,
    });
    await rabbit.publish('print.failed', event);
    for (const message of await Promise.all(messages)) {
      expect(message).toEqual({ type: 'print.failed', data: event.data, at: event.occurred_at });
    }
    sockets.forEach((socket) => socket.close());
  });

  it('delivers the call of a table to both consoles, whatever their role', async () => {
    const sockets = [
      connect(String(bases[0]), await identity.sign({ role: 'kitchen' })),
      connect(String(bases[1]), await identity.sign({ role: 'floor' })),
    ];
    await Promise.all(sockets.map(opened));
    const messages = sockets.map(nextMessage);
    const event = envelope('table.called', {
      table_id: '44444444-4444-4444-8444-444444444444',
      table_label: '4',
      kind: 'bill',
    });
    await rabbit.publish('table.called', event);
    for (const message of await Promise.all(messages)) {
      expect(message).toEqual({ type: 'table.called', data: event.data, at: event.occurred_at });
    }
    sockets.forEach((socket) => socket.close());
  });

  it('delivers an event sent twice only once', async () => {
    const [socket] = await both();
    const seen: string[] = [];
    socket?.on('message', (raw: Buffer) => seen.push((JSON.parse(raw.toString()) as { type: string }).type));
    const event = envelope('menu.availability', { product_id: 'p', is_available: false, reason: null });
    await rabbit.publish('menu.availability', event);
    await rabbit.publish('menu.availability', event);
    await rabbit.publish(
      'order.items_sent',
      envelope('order.items_sent', { order_id: 'o', item_ids: ['i'], station: 'bar' }),
    );
    await vi.waitFor(() => expect(seen).toContain('order.items_sent'));
    expect(seen.filter((type) => type === 'menu.availability')).toHaveLength(1);
  });

  it('closes a revoked device within 1 s and refuses it afterwards', async () => {
    const sockets = await both({ dev: 'tablet' });
    const codes = sockets.map(closeCode);
    const sentAt = Date.now();
    await rabbit.publish('device.revoked', revokeEvent('tablet'));
    expect(await Promise.all(codes)).toEqual([4401, 4401]);
    expect(Date.now() - sentAt).toBeLessThan(1000);
    const again = connect(String(bases[1]), await identity.sign({ dev: 'tablet' }));
    expect(await refusal(again)).toContain('401');
  });

  it('puts an event that breaks its contract aside and keeps consuming', async () => {
    const [socket] = await both();
    await rabbit.publish('venue.status', { type: 'venue.status', nope: true });
    const message = nextMessage(socket as NonNullable<typeof socket>);
    await rabbit.publish('venue.status', pauseEvent());
    expect((await message).type).toBe('venue.status');
  });

  it('asks the consoles to resync after the broker connection is lost', async () => {
    const [socket] = await both();
    const message = nextMessage(socket as NonNullable<typeof socket>);
    await brokers[0]?.close();
    expect((await message).type).toBe('resync');
  });

  it('closes the console of a session identity ended, and refuses it afterwards', async () => {
    const sockets = await both({ sid: 'ended' });
    const codes = sockets.map(closeCode);
    const commands = new Redis(config().VALKEY_URL);
    await createSessionDenylist(commands).add(['ended']);
    commands.disconnect();
    expect(await Promise.all(codes)).toEqual([4401, 4401]);
    const again = connect(String(bases[0]), await identity.sign({ sid: 'ended' }));
    expect(await refusal(again)).toContain('401');
  });

  it('is ready when Valkey and RabbitMQ answer', async () => {
    expect((await request(instances[1]?.server).get('/readyz')).status).toBe(200);
  });
});

describe('a failing delivery', () => {
  it('forgets the event, gives it back and delivers it on the next try', async () => {
    const broker = createBroker(rabbit.url, { declareExchanges: true });
    const commands = new Redis(`redis://${valkey.getHost()}:${String(valkey.getMappedPort(6379))}`);
    for (const instance of instances) await instance.stop();
    instances = [];
    const errors: unknown[] = [];
    const published: string[] = [];
    let failures = 1;
    const consumer = await startConsumer({
      broker,
      retryMs: 20,
      onResubscribe: () => {},
      onError: (error) => errors.push(error),
      state: {
        firstTime: () => Promise.resolve(true),
        forget: () => Promise.reject(new Error('forget failed')),
        publish: (delivery) => {
          if (failures-- > 0) return Promise.reject(new Error('valkey is down'));
          published.push(delivery.id);
          return Promise.resolve();
        },
      },
    });
    const event = pauseEvent();
    await rabbit.publish('venue.status', event);
    await vi.waitFor(() => expect(published).toContain(event.id), { timeout: 5000 });
    expect(errors).toHaveLength(2);
    await consumer.stop();
    await broker.close();
    commands.disconnect();
  });

  it('keeps trying while the broker cannot be reached', async () => {
    const real = createBroker(rabbit.url, { declareExchanges: true });
    let attempts = 0;
    const errors: unknown[] = [];
    const consumer = await startConsumer({
      broker: {
        ...real,
        confirmChannel: () => (attempts++ === 0 ? Promise.reject(new Error('down')) : real.confirmChannel()),
      },
      retryMs: 20,
      onResubscribe: () => {},
      onError: (error) => errors.push(error),
      state: {
        firstTime: () => Promise.resolve(true),
        forget: () => Promise.resolve(),
        publish: () => Promise.resolve(),
      },
    });
    expect(errors).toHaveLength(1);
    await consumer.stop();
    await real.close();
  });
});

describe('a cancelled consumer and a default broker', () => {
  it('subscribes again when its queue is deleted', async () => {
    const broker = createBroker(rabbit.url, { declareExchanges: true });
    let again = 0;
    const consumer = await startConsumer({
      broker,
      retryMs: 20,
      onResubscribe: () => (again += 1),
      onError: () => {},
      state: {
        firstTime: () => Promise.resolve(true),
        forget: () => Promise.resolve(),
        publish: () => Promise.resolve(),
      },
    });
    const channel = await broker.channel();
    await channel.deleteQueue('realtime.events');
    await vi.waitFor(() => expect(again).toBe(1), { timeout: 5000 });
    await consumer.stop();
    await broker.close();
  });

  it('ends when stopped while it is subscribing again', async () => {
    const real = createBroker(rabbit.url, { declareExchanges: true });
    let release = () => {};
    const held = new Promise<void>((resolve) => (release = resolve));
    let calls = 0;
    const consumer = await startConsumer({
      broker: {
        ...real,
        confirmChannel: async () => {
          if (calls++ > 0) await held;
          return real.confirmChannel();
        },
      },
      retryMs: 20,
      onResubscribe: () => {},
      onError: () => {},
      state: {
        firstTime: () => Promise.resolve(true),
        forget: () => Promise.resolve(),
        publish: () => Promise.resolve(),
      },
    });
    await real.close();
    await vi.waitFor(() => expect(calls).toBe(2), { timeout: 5000 });
    const stopping = consumer.stop();
    release();
    await stopping;
    await real.close();
  });

  it('connects with the broker of its settings', async () => {
    const instance = await startRealtime(config(), logger);
    await instance.stop();
  });

  it('forgets an event id', async () => {
    const commands = new Redis(config().VALKEY_URL);
    const state = createSharedState(commands, commands);
    expect(await state.firstTime('x')).toBe(true);
    expect(await state.firstTime('x')).toBe(false);
    await state.forget('x');
    expect(await state.firstTime('x')).toBe(true);
    commands.disconnect();
  });
});

describe('settings', () => {
  it('names the missing variables and never their values', () => {
    expect(() => loadRealtimeConfig({ RABBITMQ_URL: 'secret-value' })).toThrow(/VALKEY_URL/);
    expect(() => loadRealtimeConfig({ RABBITMQ_URL: 'secret-value' })).not.toThrow(/secret-value/);
  });
});
