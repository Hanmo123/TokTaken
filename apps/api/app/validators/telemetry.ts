import { REALTIME_MAX_REQUESTS_PER_BATCH, TURN_DURATION_SOURCES } from '@toktaken/shared'
import vine from '@vinejs/vine'

const ISO_TIMESTAMP_PATTERN = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/
/** Safe single-request upper bound preventing JS precision loss and BIGINT cost overflows. */
const MAX_REQUEST_TOKEN_COUNT = 10_000_000_000
const MAX_INT32 = 2_147_483_647

const realtimeTimestampRule = vine.createRule((value, _options, field) => {
  if (typeof value === 'number') {
    if (!Number.isFinite(value) || value <= 0) {
      field.report(
        'The {{ field }} field must be a positive finite epoch millisecond timestamp',
        'realtimeTimestamp',
        field
      )
    }
    return
  }

  if (typeof value === 'string') {
    const trimmed = value.trim()
    if (!ISO_TIMESTAMP_PATTERN.test(trimmed) || Number.isNaN(Date.parse(trimmed))) {
      field.report(
        'The {{ field }} field must be a valid ISO-8601 timestamp with timezone offset',
        'realtimeTimestamp',
        field
      )
      return
    }
    field.mutate(trimmed, field)
    return
  }

  field.report(
    'The {{ field }} field must be a finite epoch millisecond number or ISO-8601 timestamp string',
    'realtimeTimestamp',
    field
  )
})

const createCacheWriteTierSchema = () =>
  vine.object({
    ttlSeconds: vine.number().min(1).max(MAX_INT32).withoutDecimals(),
    tokens: vine.number().min(0).max(MAX_REQUEST_TOKEN_COUNT).withoutDecimals(),
  })

const createRequestTokenUsageSchema = () =>
  vine.object({
    inputTokens: vine.number().min(0).max(MAX_REQUEST_TOKEN_COUNT).withoutDecimals(),
    outputTokens: vine.number().min(0).max(MAX_REQUEST_TOKEN_COUNT).withoutDecimals(),
    cacheReadTokens: vine.number().min(0).max(MAX_REQUEST_TOKEN_COUNT).withoutDecimals().optional(),
    cacheWriteTokens: vine
      .number()
      .min(0)
      .max(MAX_REQUEST_TOKEN_COUNT)
      .withoutDecimals()
      .optional(),
    cacheWriteTiers: vine.array(createCacheWriteTierSchema()).maxLength(16).optional(),
    reasoningTokens: vine.number().min(0).max(MAX_REQUEST_TOKEN_COUNT).withoutDecimals().optional(),
  })

// Preserve malformed timings as an invalid numeric sentinel. The shared HTTP/WS service
// logs and replaces them field by field, before timestamp arithmetic or persistence.
function parseTiming(value: unknown): number {
  if (typeof value === 'string' && /^\d+$/.test(value.trim())) value = Number(value)
  return typeof value === 'number' && Number.isFinite(value) ? value : -1
}

const createTelemetryRequestSchema = () =>
  vine.object({
    requestId: vine.string().trim().minLength(1).maxLength(128).optional(),
    sequence: vine.number().min(0).max(2_147_483_647).withoutDecimals().optional(),
    model: vine.string().trim().minLength(1).maxLength(128),
    provider: vine.string().trim().minLength(1).maxLength(64).optional(),
    type: vine.enum(['main', 'subagent', 'compact', 'other'] as const),
    subagentRole: vine.string().trim().maxLength(64).optional(),
    reasoningEffort: vine.string().trim().maxLength(32).optional(),
    status: vine.enum(['ok', 'error', 'rate_limited', 'timeout', 'cancelled'] as const).optional(),
    errorCode: vine.string().trim().maxLength(64).optional(),
    httpStatus: vine.number().min(100).max(599).withoutDecimals().optional(),
    stopReason: vine
      .enum(['end_turn', 'tool_use', 'max_tokens', 'stop_sequence', 'error', 'other'] as const)
      .optional(),
    streaming: vine.boolean().optional(),
    startedAt: vine.string().trim().maxLength(64).optional(),
    ttftMs: vine
      .number()
      .parse((value) => (value === null || value === undefined ? value : parseTiming(value)))
      .nullable()
      .optional(),
    durationMs: vine.number().parse(parseTiming),
    usage: createRequestTokenUsageSchema(),
    tags: vine.record(vine.string().maxLength(256)).optional(),
  })

const createTelemetryTurnProperties = () => ({
  sessionId: vine.string().trim().minLength(1).maxLength(128),
  turnId: vine.string().trim().minLength(1).maxLength(128),
  parentTurnId: vine.string().trim().minLength(1).maxLength(128).optional(),
  harness: vine.string().trim().minLength(1).maxLength(64),
  harnessVersion: vine.string().trim().maxLength(64).optional(),
  projectKey: vine.string().trim().maxLength(128).optional(),
  status: vine.enum(['completed', 'error', 'cancelled', 'max_steps'] as const).optional(),
  startedAt: vine.string().trim().maxLength(64).optional(),
  endedAt: vine.string().trim().minLength(1).maxLength(64),
  durationMs: vine.number().parse(parseTiming),
  durationSource: vine.enum(TURN_DURATION_SOURCES).nullable().optional(),
  // The JSON body / WS frame bounds the whole turn, including every request.
  requests: vine.array(createTelemetryRequestSchema()).minLength(1),
  tags: vine.record(vine.string().maxLength(256)).optional(),
})

const createTelemetryRealtimeRequestSchema = () =>
  vine.object({
    requestId: vine.string().trim().minLength(1).maxLength(128),
    model: vine.string().trim().minLength(1).maxLength(128),
    inputTokens: vine.number().min(0).max(MAX_REQUEST_TOKEN_COUNT).withoutDecimals(),
    outputTokens: vine.number().min(0).max(MAX_REQUEST_TOKEN_COUNT).withoutDecimals(),
    cacheReadTokens: vine.number().min(0).max(MAX_REQUEST_TOKEN_COUNT).withoutDecimals().optional(),
    cacheWriteTokens: vine
      .number()
      .min(0)
      .max(MAX_REQUEST_TOKEN_COUNT)
      .withoutDecimals()
      .optional(),
    occurredAt: vine
      .any()
      .use(realtimeTimestampRule())
      .transform((value): number | string => value as number | string)
      .optional(),
  })

export const ingestTurnValidator = vine.create(createTelemetryTurnProperties())

export const ingestTurnBatchValidator = vine.create({
  turns: vine.array(vine.object(createTelemetryTurnProperties())).minLength(1).maxLength(200),
})

export const ingestRealtimeValidator = vine.create({
  harness: vine.string().trim().maxLength(64).optional(),
  projectKey: vine.string().trim().maxLength(128).optional(),
  requests: vine
    .array(createTelemetryRealtimeRequestSchema())
    .minLength(1)
    .maxLength(REALTIME_MAX_REQUESTS_PER_BATCH),
})
