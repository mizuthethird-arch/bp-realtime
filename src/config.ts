import { z } from 'zod';

const schema = z.object({
  SERVICE_NAME: z.string().min(1).default('bp-realtime'),
  PORT: z.coerce.number().int().min(1).max(65535).default(3000),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),
  RABBITMQ_URL: z.url(),
  VALKEY_URL: z.url(),
  JWKS_URL: z.url(),
  JWT_ISSUER: z.string().min(1),
  STAFF_COOKIE: z.string().min(1).default('__Host-bp_s_at'),
  CSRF_ALLOWED_ORIGINS: z
    .string()
    .min(1)
    .transform((value) => value.split(',').map((origin) => origin.trim())),
});

/** The settings of bp-realtime. It has no database, so the common service-kit loader does not apply. Errors name variables only. */
export function loadRealtimeConfig(source: Record<string, string | undefined> = process.env) {
  const parsed = schema.safeParse(source);
  if (!parsed.success) {
    throw new Error(
      `Invalid environment configuration: ${parsed.error.issues.map((i) => i.path.join('.')).join(', ')}`,
    );
  }
  return parsed.data;
}
