import { createHash } from 'node:crypto'
import { inject } from '@adonisjs/core'
import logger from '@adonisjs/core/services/logger'
import { isTelemetryTiming } from '@toktaken/shared'
import type {
  NormalizedTokenUsage,
  RequestTokenUsageInput,
  TelemetryRealtimeIngestInput,
  TelemetryRequestRecord,
  TelemetryTurnBatchIngestInput,
  TelemetryTurnBatchIngestResponse,
  TelemetryTurnIngestInput,
  TelemetryTurnIngestRecord,
  TelemetryTurnIngestResponse,
  TelemetryTurnRecord,
} from '@toktaken/shared'
import type { AuthenticatedDeviceContext } from '#dtos/device_dto'
import { TelemetryPayloadValidationException } from '#exceptions/telemetry_exception'
import ModelPricingService from '#services/model_pricing_service'
import { TelemetryStoreContract } from '#telemetry/contracts/telemetry_store_contract'
import { RealtimeTelemetryStoreContract } from '#telemetry/realtime/realtime_store_contract'

const ISO_TIMESTAMP_PATTERN = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/
const MAX_REQUEST_ID_LENGTH = 128

/**
 * Application service responsible for validating, normalizing, pricing, aggregating, and
 * persisting turn-level LLM token telemetry batches reported by registered devices.
 *
 * Depends strictly on `TelemetryStoreContract` and `ModelPricingService`, making it
 * completely agnostic to whether events are persisted into PostgreSQL/TimescaleDB or Apache Doris.
 */
@inject()
export default class TelemetryIngestService {
  constructor(
    private readonly telemetryStore: TelemetryStoreContract,
    private readonly modelPricingService: ModelPricingService,
    private readonly realtimeStore: RealtimeTelemetryStoreContract
  ) {}

  ingestRealtime(
    input: TelemetryRealtimeIngestInput,
    deviceContext: AuthenticatedDeviceContext
  ): number {
    return this.realtimeStore.ingestRealtime(input, deviceContext)
  }

  async ingestTurn(
    input: TelemetryTurnIngestInput,
    deviceContext: AuthenticatedDeviceContext
  ): Promise<TelemetryTurnIngestResponse> {
    const ingestedAt = new Date().toISOString()
    const record = this.buildTurnIngestRecord(input, deviceContext, ingestedAt)
    const response = await this.telemetryStore.ingestTurn(record)
    if (!response.duplicate) {
      this.realtimeStore.syncFromTurnRecords([record])
    }
    return response
  }

  async ingestTurnBatch(
    input: TelemetryTurnBatchIngestInput,
    deviceContext: AuthenticatedDeviceContext
  ): Promise<TelemetryTurnBatchIngestResponse> {
    const ingestedAt = new Date().toISOString()
    const records = input.turns.map((turn) =>
      this.buildTurnIngestRecord(turn, deviceContext, ingestedAt)
    )
    const response = await this.telemetryStore.ingestTurnBatch(records)
    const acceptedRecords = records.filter((_, index) => !response.results[index]?.duplicate)
    if (acceptedRecords.length > 0) {
      this.realtimeStore.syncFromTurnRecords(acceptedRecords)
    }
    return response
  }

  buildTurnIngestRecord(
    input: TelemetryTurnIngestInput,
    deviceContext: AuthenticatedDeviceContext,
    ingestedAt: string
  ): TelemetryTurnIngestRecord {
    const endedAt = parseIsoTimestamp(input.endedAt, 'endedAt')
    const turnStartedAt = input.startedAt ? parseIsoTimestamp(input.startedAt, 'startedAt') : null

    const harness = input.harness.trim()
    const harnessVersion = normalizeOptionalString(input.harnessVersion)
    const projectKey = normalizeOptionalString(input.projectKey)
    const parentTurnId = normalizeOptionalString(input.parentTurnId)

    const invalidTurnDuration = !isTelemetryTiming(input.durationMs)
    let invalidRequestDurations = 0
    let invalidTtfts = 0
    const seenRequestIds = new Set<string>()
    const normalizedRequests: TelemetryRequestRecord[] = []

    let turnInputTokens = 0
    let turnOutputTokens = 0
    let turnCacheReadTokens = 0
    let turnCacheWriteTokens = 0
    let turnReasoningTokens = 0
    let turnTotalTokens = 0
    let turnCostNanoUsd = 0
    let turnCacheSavingsNanoUsd = 0
    let errorRequestCount = 0
    const turnCacheWriteByTtl: Record<string, number> = {}

    for (const [index, req] of input.requests.entries()) {
      const sequence = req.sequence ?? index
      const requestId = req.requestId?.trim() || buildFallbackRequestId(input.turnId, sequence)

      if (seenRequestIds.has(requestId)) {
        throw new TelemetryPayloadValidationException(
          `Duplicate requestId "${requestId}" within turn "${input.turnId}".`
        )
      }
      seenRequestIds.add(requestId)

      const requestStartedAt = req.startedAt
        ? parseIsoTimestamp(req.startedAt, `requests[${index}].startedAt`)
        : null
      const durationMs = isTelemetryTiming(req.durationMs) ? req.durationMs : 0
      const ttftMs = isTelemetryTiming(req.ttftMs) ? req.ttftMs : null
      if (durationMs !== req.durationMs) invalidRequestDurations++
      if (req.ttftMs !== null && req.ttftMs !== undefined && ttftMs === null) invalidTtfts++
      const requestOccurredAt = requestStartedAt
        ? new Date(Date.parse(requestStartedAt) + durationMs).toISOString()
        : endedAt

      const model = req.model.trim()
      const normalizedUsage = normalizeRequestUsage(req.usage, requestId)
      const { costNanoUsd, cacheSavingsNanoUsd } = this.modelPricingService.estimateUsageCostNano(
        model,
        normalizedUsage
      )
      const requestStatus = req.status ?? 'ok'
      if (requestStatus !== 'ok') {
        errorRequestCount += 1
      }

      turnInputTokens += normalizedUsage.inputTokens
      turnOutputTokens += normalizedUsage.outputTokens
      turnCacheReadTokens += normalizedUsage.cacheReadTokens
      turnCacheWriteTokens += normalizedUsage.cacheWriteTokens
      turnReasoningTokens += normalizedUsage.reasoningTokens
      turnTotalTokens += normalizedUsage.totalTokens
      turnCostNanoUsd = Math.min(Number.MAX_SAFE_INTEGER, turnCostNanoUsd + costNanoUsd)
      turnCacheSavingsNanoUsd = Math.min(
        Number.MAX_SAFE_INTEGER,
        turnCacheSavingsNanoUsd + cacheSavingsNanoUsd
      )

      for (const [ttlKey, tokens] of Object.entries(normalizedUsage.cacheWriteByTtl)) {
        turnCacheWriteByTtl[ttlKey] = (turnCacheWriteByTtl[ttlKey] ?? 0) + tokens
      }

      normalizedRequests.push({
        occurredAt: requestOccurredAt,
        ingestedAt,
        deviceId: deviceContext.deviceId,
        ownerUserId: deviceContext.ownerUserId,
        organizationId: deviceContext.organizationId,
        scopeType: deviceContext.scopeType,
        scopeId: deviceContext.scopeId,
        sessionId: input.sessionId,
        turnId: input.turnId,
        requestId,
        sequence,
        harness,
        harnessVersion,
        projectKey,
        provider: normalizeOptionalString(req.provider),
        model,
        type: req.type,
        subagentRole: normalizeOptionalString(req.subagentRole),
        reasoningEffort: normalizeReasoningEffort(req.reasoningEffort),
        status: requestStatus,
        errorCode: normalizeOptionalString(req.errorCode),
        httpStatus: req.httpStatus ?? null,
        stopReason: req.stopReason ?? null,
        streaming: req.streaming ?? null,
        startedAt: requestStartedAt,
        ttftMs,
        durationMs,
        usage: normalizedUsage,
        costNanoUsd,
        cacheSavingsNanoUsd,
        tags: req.tags ? { ...req.tags } : null,
      })
    }

    if (invalidTurnDuration || invalidRequestDurations || invalidTtfts) {
      logger.warn(
        {
          event: 'telemetry.timing_degraded',
          deviceId: deviceContext.deviceId,
          turnId: input.turnId,
          harness,
          invalidTurnDuration,
          invalidRequestDurations,
          invalidTtfts,
        },
        'Discarded invalid telemetry timings'
      )
    }

    const turnRecord: TelemetryTurnRecord = {
      occurredAt: endedAt,
      ingestedAt,
      deviceId: deviceContext.deviceId,
      ownerUserId: deviceContext.ownerUserId,
      organizationId: deviceContext.organizationId,
      scopeType: deviceContext.scopeType,
      scopeId: deviceContext.scopeId,
      sessionId: input.sessionId,
      turnId: input.turnId,
      parentTurnId,
      harness,
      harnessVersion,
      projectKey,
      status: input.status ?? 'completed',
      startedAt: turnStartedAt,
      endedAt,
      durationMs: invalidTurnDuration ? 0 : input.durationMs,
      durationSource:
        invalidTurnDuration || (input.durationMs === 0 && input.durationSource)
          ? 'unknown'
          : (input.durationSource ?? null),
      requestCount: normalizedRequests.length,
      errorRequestCount,
      usage: {
        inputTokens: turnInputTokens,
        outputTokens: turnOutputTokens,
        cacheReadTokens: turnCacheReadTokens,
        cacheWriteTokens: turnCacheWriteTokens,
        cacheWriteByTtl: turnCacheWriteByTtl,
        reasoningTokens: turnReasoningTokens,
        totalTokens: turnTotalTokens,
      },
      costNanoUsd: turnCostNanoUsd,
      cacheSavingsNanoUsd: turnCacheSavingsNanoUsd,
      tags: input.tags ? { ...input.tags } : null,
    }

    return {
      turn: turnRecord,
      requests: normalizedRequests,
    }
  }
}

function buildFallbackRequestId(turnId: string, sequence: number): string {
  const raw = `${turnId}:${sequence}`
  if (raw.length <= MAX_REQUEST_ID_LENGTH) {
    return raw
  }
  const digest = createHash('sha256').update(raw).digest('hex').slice(0, 16)
  const suffix = `:h:${digest}`
  const prefix = turnId.slice(0, Math.max(0, MAX_REQUEST_ID_LENGTH - suffix.length))
  return `${prefix}${suffix}`
}

function normalizeRequestUsage(
  usage: RequestTokenUsageInput,
  requestId: string
): NormalizedTokenUsage {
  const inputTokens = usage.inputTokens
  const outputTokens = usage.outputTokens
  const cacheReadTokens = usage.cacheReadTokens ?? 0
  const reasoningTokens = usage.reasoningTokens ?? 0

  if (reasoningTokens > outputTokens) {
    throw new TelemetryPayloadValidationException(
      `Request "${requestId}" reasoningTokens (${reasoningTokens}) cannot exceed outputTokens (${outputTokens}).`
    )
  }

  const seenTtls = new Set<number>()
  const cacheWriteByTtl: Record<string, number> = {}
  let tierSum = 0

  for (const tier of usage.cacheWriteTiers ?? []) {
    if (seenTtls.has(tier.ttlSeconds)) {
      throw new TelemetryPayloadValidationException(
        `Request "${requestId}" contains duplicate cacheWriteTiers ttlSeconds (${tier.ttlSeconds}).`
      )
    }
    seenTtls.add(tier.ttlSeconds)
    tierSum += tier.tokens
    if (tier.tokens > 0) {
      cacheWriteByTtl[String(tier.ttlSeconds)] = tier.tokens
    }
  }

  let cacheWriteTokens: number
  if (usage.cacheWriteTokens === undefined) {
    cacheWriteTokens = tierSum
  } else {
    if (tierSum > usage.cacheWriteTokens) {
      throw new TelemetryPayloadValidationException(
        `Request "${requestId}" cacheWriteTiers sum (${tierSum}) exceeds cacheWriteTokens (${usage.cacheWriteTokens}).`
      )
    }
    cacheWriteTokens = usage.cacheWriteTokens
  }

  const totalTokens = inputTokens + cacheReadTokens + cacheWriteTokens + outputTokens

  return {
    inputTokens,
    outputTokens,
    cacheReadTokens,
    cacheWriteTokens,
    cacheWriteByTtl,
    reasoningTokens,
    totalTokens,
  }
}

function parseIsoTimestamp(rawValue: string, fieldName: string): string {
  const trimmed = rawValue.trim()
  if (!ISO_TIMESTAMP_PATTERN.test(trimmed)) {
    throw new TelemetryPayloadValidationException(
      `Field "${fieldName}" must be a valid ISO-8601 timestamp with timezone offset.`
    )
  }

  const parsedMs = Date.parse(trimmed)
  if (Number.isNaN(parsedMs)) {
    throw new TelemetryPayloadValidationException(
      `Field "${fieldName}" could not be parsed as a valid timestamp.`
    )
  }

  return new Date(parsedMs).toISOString()
}

function normalizeOptionalString(value: string | undefined): string | null {
  if (typeof value !== 'string') {
    return null
  }
  const trimmed = value.trim()
  return trimmed.length > 0 ? trimmed : null
}

function normalizeReasoningEffort(value: string | undefined): string | null {
  const normalized = normalizeOptionalString(value)
  return normalized ? normalized.toLowerCase() : null
}
