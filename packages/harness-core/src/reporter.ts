import { spawn } from 'node:child_process'
import type { TelemetryTurnIngestInput } from '@toktaken/shared'
import {
  IngestHttpError,
  TokTakenIngestClient,
  TURN_BATCH_BODY_BYTES,
  type TokTakenTransportClient,
} from './client.js'
import { DEFAULT_UPSTREAM_NAME, normalizeUpstreamName } from './config.js'
import { LEGACY_TURN_REQUEST_LIMIT, sanitizeTurnPayload } from './normalizer.js'
import { DiskSpoolStore, isPendingForUpstream } from './spool.js'
import type {
  FlushProgress,
  FlushSummary,
  ReporterLogger,
  ReportTurnResult,
  ResolvedReporterConfig,
  ResolvedUpstreamConfig,
  SpoolEntry,
  SpoolTargetDelivery,
  UpstreamFlushSummary,
} from './types.js'

const MAX_RETRY_ATTEMPTS = 20
const BATCH_FLUSH_SIZE = 50

/** Bound UTF-8 JSON for {turns:[...]}, keeping a single oversized turn intact. */
function* splitByBodySize(items: PreparedFlushItem[]): Generator<PreparedFlushItem[]> {
  const overhead = Buffer.byteLength('{"turns":[]}')
  let bytes = overhead
  let batch: PreparedFlushItem[] = []
  for (const item of items) {
    const size = Buffer.byteLength(JSON.stringify(item.entry.payload))
    if (batch.length && bytes + 1 + size > TURN_BATCH_BODY_BYTES) {
      yield batch
      batch = []
      bytes = overhead
    }
    bytes += size + (batch.length ? 1 : 0)
    batch.push(item)
  }
  if (batch.length) yield batch
}

// A proxy body limit or an older server's array validator can reject a complete turn.
// Keep it recoverable without splitting the logical turn or blocking unrelated spool items.
function isTurnSizeRejection(error: IngestHttpError, turn: TelemetryTurnIngestInput): boolean {
  if (error.status === 413) return true
  return (
    error.status === 422 &&
    turn.requests.length > LEGACY_TURN_REQUEST_LIMIT &&
    (error.code === 'HTTP_422' || error.code === 'E_VALIDATION_ERROR')
  )
}

interface PreparedFlushItem {
  entry: SpoolEntry
  deliveries: Record<string, SpoolTargetDelivery>
  mutated: boolean
  maxAttempts: number
  latestAttemptAt?: string
  latestError?: string
}

export interface TelemetryReporterOptions {
  config: ResolvedReporterConfig
  spool: DiskSpoolStore
  logger: ReporterLogger
  /** Legacy single-upstream client override (bound to the primary upstream). */
  client?: TokTakenTransportClient
  /** Optional per-upstream client map keyed by upstream name. */
  clients?: Record<string, TokTakenTransportClient>
  /** Optional custom fetch implementation used when constructing upstream clients. */
  fetchImpl?: typeof fetch
}

export interface EnqueueTurnsOptions {
  /** Restrict enqueued turns to specific upstream name(s) instead of all enabled upstreams. */
  targetUpstreams?: readonly string[]
  /** Optional progress callback invoked while staging turns into the local spool. */
  onProgress?: (progress: { completed: number; total: number; remaining: number }) => void
}

export interface FlushOptions {
  maxItems?: number
  /** Optionally flush only a single named upstream. */
  upstream?: string
  /** Optionally flush a specific subset of named upstreams in parallel. */
  upstreams?: readonly string[]
  /** Optional progress callback invoked before and after each upload batch. */
  onProgress?: (progress: FlushProgress) => void
}

/**
 * Coordinates turn sanitization, local spool buffering, multi-upstream fan-out
 * HTTP ingestion with per-upstream failure isolation, and non-blocking background flush.
 */
export class TelemetryReporter {
  private readonly config: ResolvedReporterConfig
  private readonly spool: DiskSpoolStore
  private readonly logger: ReporterLogger
  private readonly allUpstreams: ResolvedUpstreamConfig[]
  private readonly clientByUpstream: Map<string, TokTakenTransportClient>

  constructor(options: TelemetryReporterOptions) {
    this.config = options.config
    this.spool = options.spool
    this.logger = options.logger
    this.allUpstreams = resolveConfiguredUpstreams(options.config)
    this.clientByUpstream = new Map()

    const primaryName =
      this.allUpstreams.find((u) => u.primary)?.name ??
      this.allUpstreams[0]?.name ??
      DEFAULT_UPSTREAM_NAME

    for (const upstream of this.allUpstreams) {
      const injected =
        options.clients?.[upstream.name] ??
        (options.client && (this.allUpstreams.length === 1 || upstream.name === primaryName)
          ? options.client
          : undefined)

      this.clientByUpstream.set(
        upstream.name,
        injected ??
          new TokTakenIngestClient({
            apiUrl: upstream.apiUrl,
            deviceKey: upstream.deviceKey,
            timeoutMs: upstream.timeoutMs,
            ...(options.fetchImpl ? { fetchImpl: options.fetchImpl } : {}),
          })
      )
    }
  }

  getEnabledUpstreams(): ResolvedUpstreamConfig[] {
    return this.allUpstreams.filter((u) => u.enabled)
  }

  /**
   * Resolves and validates explicit target upstream names (or returns all enabled
   * upstreams when omitted). Throws if any requested upstream is invalid, unknown,
   * or disabled.
   */
  getTargetUpstreams(explicit?: readonly string[]): ResolvedUpstreamConfig[] {
    if (!explicit || explicit.length === 0) {
      return this.getEnabledUpstreams()
    }
    const seen = new Set<string>()
    const resolved: ResolvedUpstreamConfig[] = []
    for (const raw of explicit) {
      const name = normalizeUpstreamName(raw)
      if (!name) {
        throw new Error(`Invalid upstream name "${raw}".`)
      }
      const found = this.allUpstreams.find((u) => u.name === name)
      if (!found) {
        const known = this.allUpstreams.map((u) => u.name).join(', ')
        throw new Error(`Unknown upstream "${name}". Configured upstreams: ${known || '(none)'}`)
      }
      if (!found.enabled) {
        throw new Error(
          `Upstream "${name}" is disabled. Run \`toktaken upstream enable ${name}\` first.`
        )
      }
      if (!seen.has(found.name)) {
        seen.add(found.name)
        resolved.push(found)
      }
    }
    return resolved
  }

  async enqueueTurns(
    turns: readonly TelemetryTurnIngestInput[],
    options: EnqueueTurnsOptions = {}
  ): Promise<number> {
    if (this.config.disabled || turns.length === 0) {
      return 0
    }

    const targets = this.resolveTargetUpstreamNames(options.targetUpstreams)
    if (targets.length === 0) {
      return 0
    }

    const total = turns.length
    options.onProgress?.({ completed: 0, total, remaining: total })

    const sanitizedTurns: TelemetryTurnIngestInput[] = []
    for (const turn of turns) {
      if (turn.requests && turn.requests.length > 0) {
        const sanitized = sanitizeTurnPayload(turn)
        if (sanitized.requests.length > 0) {
          sanitizedTurns.push(sanitized)
        }
      }
    }

    if (sanitizedTurns.length === 0) {
      options.onProgress?.({ completed: total, total, remaining: 0 })
      return 0
    }

    const skippedCount = total - sanitizedTurns.length
    await this.spool.enqueueBatch(sanitizedTurns, {
      targetUpstreams: targets,
      ...(options.onProgress
        ? {
            onProgress: (step) => {
              const completed = Math.min(total, step.completed + skippedCount)
              options.onProgress?.({
                completed,
                total,
                remaining: Math.max(0, total - completed),
              })
            },
          }
        : {}),
    })
    return sanitizedTurns.length
  }

  async reportTurnSync(turn: TelemetryTurnIngestInput): Promise<ReportTurnResult> {
    if (this.config.disabled || !turn.requests || turn.requests.length === 0) {
      return { status: 'skipped', turnId: turn.turnId }
    }

    const enabled = this.getEnabledUpstreams()
    if (enabled.length === 0) {
      return { status: 'skipped', turnId: turn.turnId }
    }

    const sanitized = sanitizeTurnPayload(turn)
    if (sanitized.requests.length === 0) {
      return { status: 'skipped', turnId: sanitized.turnId }
    }

    const nowIso = new Date().toISOString()
    const deliveries: Record<string, SpoolTargetDelivery> = {}
    let anySent = false
    let anyDuplicate = false
    let anyTransient = false
    let firstError: string | undefined

    await Promise.all(
      enabled.map(async (upstream) => {
        const client = this.clientByUpstream.get(upstream.name)!
        try {
          const response = await client.ingestTurn(sanitized)
          deliveries[upstream.name] = {
            status: response.duplicate ? 'duplicate' : 'sent',
            attempts: 1,
            lastAttemptAt: nowIso,
          }
          if (response.duplicate) {
            anyDuplicate = true
          } else {
            anySent = true
          }
          this.logger.debug('Ingested turn directly', {
            upstream: upstream.name,
            turnId: response.turnId,
            duplicate: response.duplicate,
            requests: response.acceptedRequests,
          })
        } catch (error) {
          const message = error instanceof Error ? error.message : String(error)
          firstError ??= message

          if (
            error instanceof IngestHttpError &&
            !error.retryable &&
            !isTurnSizeRejection(error, sanitized)
          ) {
            deliveries[upstream.name] = {
              status: 'dropped',
              attempts: 1,
              lastAttemptAt: nowIso,
              lastError: `${error.code}: ${error.message}`.slice(0, 500),
            }
            this.logger.error('Dropped non-retryable turn payload', {
              upstream: upstream.name,
              turnId: sanitized.turnId,
              status: error.status,
              code: error.code,
              error: error.message,
            })
            return
          }

          anyTransient = true
          deliveries[upstream.name] = {
            status: 'pending',
            attempts: 1,
            lastAttemptAt: nowIso,
            lastError: message.slice(0, 500),
          }
          this.logger.warn('Buffered turn into spool after transient failure', {
            upstream: upstream.name,
            turnId: sanitized.turnId,
            error: message,
          })
        }
      })
    )

    if (anyTransient) {
      await this.spool.enqueue(sanitized, { deliveries })
      return {
        status: 'spooled',
        turnId: sanitized.turnId,
        ...(firstError ? { error: firstError } : {}),
      }
    }

    if (anySent) {
      return { status: 'sent', turnId: sanitized.turnId }
    }
    if (anyDuplicate) {
      return { status: 'duplicate', turnId: sanitized.turnId }
    }
    return {
      status: 'skipped',
      turnId: sanitized.turnId,
      ...(firstError ? { error: firstError } : {}),
    }
  }

  async flush(options: FlushOptions = {}): Promise<FlushSummary> {
    const targetUpstreams = this.resolveFlushUpstreams(options)
    const entries = await this.spool.list()

    if (entries.length === 0 || this.config.disabled || targetUpstreams.length === 0) {
      const pendingByUpstream = await this.spool.countPendingByUpstream(
        targetUpstreams.map((u) => u.name)
      )
      return {
        sent: 0,
        duplicates: 0,
        deferred: 0,
        dropped: 0,
        remaining: entries.length,
        upstreams: targetUpstreams.map((u) => ({
          name: u.name,
          apiUrl: u.apiUrl,
          sent: 0,
          duplicates: 0,
          deferred: 0,
          dropped: 0,
          remaining: pendingByUpstream[u.name] ?? 0,
        })),
      }
    }

    const configuredNames = new Set(this.allUpstreams.map((u) => u.name))
    const enabledNames = this.getEnabledUpstreams().map((u) => u.name)
    const limit = options.maxItems ?? entries.length
    const isMultiUpstream = this.allUpstreams.length > 1

    const dueCount = entries.reduce((count, entry) => {
      const hasDue = targetUpstreams.some((u) => isPendingForUpstream(entry, u.name))
      return count + (hasDue ? 1 : 0)
    }, 0)
    const totalDue = Math.min(limit, dueCount)

    const statsByUpstream = new Map<string, UpstreamFlushSummary>()
    for (const upstream of targetUpstreams) {
      statsByUpstream.set(upstream.name, {
        name: upstream.name,
        apiUrl: upstream.apiUrl,
        sent: 0,
        duplicates: 0,
        deferred: 0,
        dropped: 0,
        remaining: 0,
      })
    }

    const emitFlushProgress = (completed: number) => {
      if (!options.onProgress || totalDue <= 0) return
      let sentSoFar = 0
      let duplicatesSoFar = 0
      let deferredSoFar = 0
      let droppedSoFar = 0
      for (const stats of statsByUpstream.values()) {
        sentSoFar += stats.sent
        duplicatesSoFar += stats.duplicates
        deferredSoFar += stats.deferred
        droppedSoFar += stats.dropped
      }
      const clampedCompleted = Math.min(totalDue, Math.max(0, completed))
      options.onProgress({
        completed: clampedCompleted,
        total: totalDue,
        remaining: Math.max(0, totalDue - clampedCompleted),
        sent: sentSoFar,
        duplicates: duplicatesSoFar,
        deferred: deferredSoFar,
        dropped: droppedSoFar,
      })
    }

    emitFlushProgress(0)

    // Per-upstream circuit breaker: if one upstream hits auth failure or network outage,
    // stop sending further turns to THAT upstream in this flush while healthy upstreams keep draining.
    const abortedUpstreams = new Set<string>()
    const batchUnsupportedUpstreams = new Set<string>()
    let processedCount = 0
    let entryCursor = 0

    while (entryCursor < entries.length && processedCount < limit) {
      const chunk: PreparedFlushItem[] = []
      const maxChunkItems = Math.min(BATCH_FLUSH_SIZE, limit - processedCount)

      while (entryCursor < entries.length && chunk.length < maxChunkItems) {
        const entry = entries[entryCursor]!
        entryCursor += 1

        // Materialize legacy entries (without explicit `deliveries`) against all currently enabled upstreams.
        const deliveries: Record<string, SpoolTargetDelivery> = entry.deliveries
          ? cloneDeliveries(entry.deliveries)
          : Object.fromEntries(
              enabledNames.map((name) => [
                name,
                {
                  status: 'pending' as const,
                  attempts: entry.attempts,
                  ...(entry.lastAttemptAt ? { lastAttemptAt: entry.lastAttemptAt } : {}),
                  ...(entry.lastError ? { lastError: entry.lastError } : {}),
                },
              ])
            )

        // Determine which selected upstreams still need delivery and haven't tripped their circuit breaker.
        const dueUpstreams = targetUpstreams.filter(
          (u) => !abortedUpstreams.has(u.name) && deliveries[u.name]?.status === 'pending'
        )

        if (dueUpstreams.length === 0) {
          // Clean up orphaned entries whose only pending targets were removed from config.
          if (!hasActivePendingDelivery(deliveries, configuredNames)) {
            await this.spool.remove(entry.id)
          }
          continue
        }

        chunk.push({
          entry,
          deliveries,
          mutated: !entry.deliveries,
          maxAttempts: entry.attempts,
          ...(entry.lastAttemptAt ? { latestAttemptAt: entry.lastAttemptAt } : {}),
          ...(entry.lastError ? { latestError: entry.lastError } : {}),
        })
        processedCount += 1
      }

      if (chunk.length === 0) {
        break
      }

      const activeUpstreams = targetUpstreams.filter((u) => !abortedUpstreams.has(u.name))

      await Promise.all(
        activeUpstreams.map(async (upstream) => {
          const upstreamItems = chunk.filter(
            (item) => item.deliveries[upstream.name]?.status === 'pending'
          )
          if (upstreamItems.length === 0) {
            return
          }

          const client = this.clientByUpstream.get(upstream.name)!
          const stats = statsByUpstream.get(upstream.name)!

          for (const items of splitByBodySize(upstreamItems)) {
            if (abortedUpstreams.has(upstream.name)) break
            await this.deliverChunkBatchWithFallback({
              upstream,
              client,
              items,
              stats,
              abortedUpstreams,
              batchUnsupportedUpstreams,
              isMultiUpstream,
            })
          }
        })
      )

      for (const item of chunk) {
        if (!hasActivePendingDelivery(item.deliveries, configuredNames)) {
          await this.spool.remove(item.entry.id)
        } else if (item.mutated) {
          const updatedEntry: SpoolEntry = {
            ...item.entry,
            attempts: item.maxAttempts,
            ...(item.latestAttemptAt ? { lastAttemptAt: item.latestAttemptAt } : {}),
            ...(item.latestError ? { lastError: item.latestError } : {}),
            deliveries: item.deliveries,
          }
          await this.spool.updateEntry(updatedEntry)
        }
      }

      emitFlushProgress(processedCount)

      if (abortedUpstreams.size >= targetUpstreams.length) {
        break
      }
    }

    const remainingTotal = await this.spool.count()
    const pendingByUpstream = await this.spool.countPendingByUpstream(
      targetUpstreams.map((u) => u.name)
    )

    let sent = 0
    let duplicates = 0
    let deferred = 0
    let dropped = 0
    const upstreamSummaries: UpstreamFlushSummary[] = []

    for (const upstream of targetUpstreams) {
      const stats = statsByUpstream.get(upstream.name)!
      stats.remaining = pendingByUpstream[upstream.name] ?? 0
      sent += stats.sent
      duplicates += stats.duplicates
      deferred += stats.deferred
      dropped += stats.dropped
      upstreamSummaries.push(stats)
    }

    return {
      sent,
      duplicates,
      deferred,
      dropped,
      remaining: remainingTotal,
      upstreams: upstreamSummaries,
    }
  }

  /**
   * Spawns a detached background `toktaken flush` process so synchronous harness hooks
   * return immediately without blocking the user's coding agent.
   */
  spawnDetachedFlush(nodePath: string, cliEntryPath: string): void {
    if (this.config.disabled) return
    try {
      const child = spawn(nodePath, [cliEntryPath, 'flush', '--quiet'], {
        detached: true,
        stdio: 'ignore',
        env: process.env,
      })
      child.unref()
    } catch (error) {
      this.logger.warn('Failed to spawn detached background flush', {
        error: error instanceof Error ? error.message : String(error),
      })
    }
  }

  private async deliverChunkBatchWithFallback(params: {
    upstream: ResolvedUpstreamConfig
    client: TokTakenTransportClient
    items: PreparedFlushItem[]
    stats: UpstreamFlushSummary
    abortedUpstreams: Set<string>
    batchUnsupportedUpstreams: Set<string>
    isMultiUpstream: boolean
  }): Promise<void> {
    const {
      upstream,
      client,
      items,
      stats,
      abortedUpstreams,
      batchUnsupportedUpstreams,
      isMultiUpstream,
    } = params
    const nowIso = new Date().toISOString()

    const sendIndividually = async () => {
      for (const item of items) {
        if (abortedUpstreams.has(upstream.name)) break
        await this.deliverSingleItem({ upstream, client, item, stats, abortedUpstreams, isMultiUpstream })
      }
    }
    if (items.length === 1 || !client.ingestTurnsBatch || batchUnsupportedUpstreams.has(upstream.name)) {
      return sendIndividually()
    }

    try {
      const batchResult = await client.ingestTurnsBatch(items.map((item) => item.entry.payload))

      for (const [idx, item] of items.entries()) {
        const turnResult = batchResult.results[idx]
        const isDuplicate = Boolean(turnResult?.duplicate)
        const currentState = item.deliveries[upstream.name] ?? {
          status: 'pending' as const,
          attempts: 0,
        }
        item.deliveries[upstream.name] = {
          status: isDuplicate ? 'duplicate' : 'sent',
          attempts: currentState.attempts + 1,
          lastAttemptAt: nowIso,
        }
        item.mutated = true
        if (isDuplicate) {
          stats.duplicates += 1
        } else {
          stats.sent += 1
        }
      }

      this.logger.debug('Flushed spooled turn batch', {
        upstream: upstream.name,
        totalTurns: batchResult.totalTurns,
        acceptedTurns: batchResult.acceptedTurns,
        duplicateTurns: batchResult.duplicateTurns,
      })
    } catch (error) {
      if (error instanceof IngestHttpError && error.status === 413) {
        // A proxy can enforce a smaller limit. Retry only the rejected portion.
        const mid = Math.ceil(items.length / 2)
        for (const part of [items.slice(0, mid), items.slice(mid)]) {
          if (abortedUpstreams.has(upstream.name)) break
          await this.deliverChunkBatchWithFallback({ ...params, items: part })
        }
        return
      }
      if (
        error instanceof IngestHttpError &&
        (error.status === 404 || error.status === 400 || error.status === 422 || !error.retryable)
      ) {
        if (error.status === 404) {
          batchUnsupportedUpstreams.add(upstream.name)
        }
        this.logger.warn('Batch ingest rejected or unsupported; falling back to per-turn flush', {
          upstream: upstream.name,
          status: error.status,
          code: error.code,
          chunkSize: items.length,
        })

        return sendIndividually()
      }

      const message = error instanceof Error ? error.message : String(error)

      if (error instanceof IngestHttpError && error.authFailure) {
        stats.deferred += items.length
        abortedUpstreams.add(upstream.name)
        this.logger.warn('Deferred batch spool flush due to missing or rejected device key', {
          upstream: upstream.name,
          code: error.code,
          error: error.message,
          chunkSize: items.length,
        })
        return
      }

      for (const item of items) {
        const currentState = item.deliveries[upstream.name] ?? {
          status: 'pending' as const,
          attempts: 0,
        }
        const nextAttempts = currentState.attempts + 1
        item.maxAttempts = Math.max(item.maxAttempts, nextAttempts)
        item.latestAttemptAt = nowIso
        item.latestError = message.slice(0, 500)

        if (nextAttempts >= MAX_RETRY_ATTEMPTS) {
          const reason = `Exceeded max retries: ${message}`
          await this.spool.writeDeadLetterForUpstream(
            item.entry,
            upstream.name,
            reason,
            isMultiUpstream
          )
          item.deliveries[upstream.name] = {
            status: 'dropped',
            attempts: nextAttempts,
            lastAttemptAt: nowIso,
            lastError: reason.slice(0, 500),
          }
          item.mutated = true
          stats.dropped += 1
          this.logger.error('Moved turn payload to dead-letter after max retries', {
            upstream: upstream.name,
            spoolId: item.entry.id,
            error: message,
          })
        } else {
          item.deliveries[upstream.name] = {
            status: 'pending',
            attempts: nextAttempts,
            lastAttemptAt: nowIso,
            lastError: message.slice(0, 500),
          }
          item.mutated = true
          stats.deferred += 1
        }
      }

      abortedUpstreams.add(upstream.name)
      this.logger.warn('Deferred batch spool flush after transient failure', {
        upstream: upstream.name,
        chunkSize: items.length,
        error: message,
      })
    }
  }

  private async deliverSingleItem(params: {
    upstream: ResolvedUpstreamConfig
    client: TokTakenTransportClient
    item: PreparedFlushItem
    stats: UpstreamFlushSummary
    abortedUpstreams: Set<string>
    isMultiUpstream: boolean
  }): Promise<void> {
    const { upstream, client, item, stats, abortedUpstreams, isMultiUpstream } = params
    const currentState = item.deliveries[upstream.name] ?? {
      status: 'pending' as const,
      attempts: 0,
    }
    const nowIso = new Date().toISOString()

    try {
      const result = await client.ingestTurn(item.entry.payload)
      item.deliveries[upstream.name] = {
        status: result.duplicate ? 'duplicate' : 'sent',
        attempts: currentState.attempts + 1,
        lastAttemptAt: nowIso,
      }
      item.mutated = true
      if (result.duplicate) {
        stats.duplicates += 1
      } else {
        stats.sent += 1
      }
      this.logger.debug('Flushed spooled turn', {
        upstream: upstream.name,
        spoolId: item.entry.id,
        turnId: result.turnId,
        duplicate: result.duplicate,
      })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      const nextAttempts = currentState.attempts + 1
      item.maxAttempts = Math.max(item.maxAttempts, nextAttempts)
      item.latestAttemptAt = nowIso
      item.latestError = message.slice(0, 500)

      if (error instanceof IngestHttpError) {
        if (isTurnSizeRejection(error, item.entry.payload)) {
          item.deliveries[upstream.name] = {
            status: 'pending',
            attempts: nextAttempts,
            lastAttemptAt: nowIso,
            lastError: `${error.code}: ${message}`.slice(0, 500),
          }
          item.mutated = true
          stats.deferred += 1
          this.logger.warn('Kept rejected turn in spool. Check upstream version and body limit.', {
            upstream: upstream.name,
            spoolId: item.entry.id,
            requests: item.entry.payload.requests.length,
            status: error.status,
          })
          return
        }
        if (!error.retryable) {
          const reason = `${error.code}: ${error.message}`
          await this.spool.writeDeadLetterForUpstream(
            item.entry,
            upstream.name,
            reason,
            isMultiUpstream
          )
          item.deliveries[upstream.name] = {
            status: 'dropped',
            attempts: nextAttempts,
            lastAttemptAt: nowIso,
            lastError: reason.slice(0, 500),
          }
          item.mutated = true
          stats.dropped += 1
          this.logger.error('Moved invalid turn payload to dead-letter', {
            upstream: upstream.name,
            spoolId: item.entry.id,
            code: error.code,
            error: error.message,
          })
          return
        }

        if (error.authFailure) {
          // Keep pending items intact until credentials are fixed; stop hammering this upstream.
          stats.deferred += 1
          abortedUpstreams.add(upstream.name)
          this.logger.warn('Deferred spool flush due to missing or rejected device key', {
            upstream: upstream.name,
            code: error.code,
            error: error.message,
          })
          return
        }
      }

      if (nextAttempts >= MAX_RETRY_ATTEMPTS) {
        const reason = `Exceeded max retries: ${message}`
        await this.spool.writeDeadLetterForUpstream(
          item.entry,
          upstream.name,
          reason,
          isMultiUpstream
        )
        item.deliveries[upstream.name] = {
          status: 'dropped',
          attempts: nextAttempts,
          lastAttemptAt: nowIso,
          lastError: reason.slice(0, 500),
        }
        item.mutated = true
        stats.dropped += 1
        this.logger.error('Moved turn payload to dead-letter after max retries', {
          upstream: upstream.name,
          spoolId: item.entry.id,
          error: message,
        })
        return
      }

      item.deliveries[upstream.name] = {
        status: 'pending',
        attempts: nextAttempts,
        lastAttemptAt: nowIso,
        lastError: message.slice(0, 500),
      }
      item.mutated = true
      stats.deferred += 1
      abortedUpstreams.add(upstream.name)
      this.logger.warn('Deferred spool flush after transient failure', {
        upstream: upstream.name,
        spoolId: item.entry.id,
        error: message,
      })
    }
  }

  private resolveTargetUpstreamNames(explicit?: readonly string[]): string[] {
    return this.getTargetUpstreams(explicit).map((u) => u.name)
  }

  private resolveFlushUpstreams(options: FlushOptions): ResolvedUpstreamConfig[] {
    const explicitList =
      options.upstreams && options.upstreams.length > 0
        ? options.upstreams
        : options.upstream
          ? [options.upstream]
          : undefined
    return this.getTargetUpstreams(explicitList)
  }
}

function resolveConfiguredUpstreams(config: ResolvedReporterConfig): ResolvedUpstreamConfig[] {
  if (Array.isArray(config.upstreams) && config.upstreams.length > 0) {
    return config.upstreams
  }
  return [
    {
      name: DEFAULT_UPSTREAM_NAME,
      apiUrl: config.apiUrl,
      deviceKey: config.deviceKey,
      enabled: true,
      timeoutMs: config.timeoutMs,
      source: config.sources.apiUrl,
      primary: true,
    },
  ]
}

function cloneDeliveries(
  deliveries: Record<string, SpoolTargetDelivery>
): Record<string, SpoolTargetDelivery> {
  const out: Record<string, SpoolTargetDelivery> = {}
  for (const [k, v] of Object.entries(deliveries)) {
    out[k] = { ...v }
  }
  return out
}

function hasActivePendingDelivery(
  deliveries: Record<string, SpoolTargetDelivery>,
  configuredNames: ReadonlySet<string>
): boolean {
  for (const [name, state] of Object.entries(deliveries)) {
    if (state.status === 'pending' && configuredNames.has(name)) {
      return true
    }
  }
  return false
}

export { isPendingForUpstream }
