import crypto from 'node:crypto'
import { mkdir, readdir, readFile, rename, unlink, writeFile } from 'node:fs/promises'
import path from 'node:path'
import type { TelemetryTurnIngestInput } from '@toktaken/shared'
import { LEGACY_TURN_REQUEST_LIMIT, sanitizeTurnPayload } from './normalizer.js'
import { orderedMap } from './stream.js'
import type { SpoolEntry, SpoolTargetDelivery } from './types.js'

export const DEFAULT_MAX_SPOOL_FILES = 50_000

const SPOOL_IO_WIDTH = 8
const SPOOL_HASH_RE = /-([0-9a-f]{16})\.json$/

export interface SpoolStoreOptions {
  spoolDir: string
  deadLetterDir: string
  /** Maximum spooled turn files retained on disk (<= 0 or Infinity disables cap). Default: 50,000. */
  maxEntries?: number
}

export interface SpoolEnqueueOptions {
  /** Normalize before writing, while still matching pre-normalization spool filenames. */
  sanitize?: boolean
  /** Target upstream names that should receive this turn. */
  targetUpstreams?: readonly string[]
  /** Optional pre-seeded per-upstream delivery states (e.g. partial sync delivery). */
  deliveries?: Record<string, SpoolTargetDelivery>
}

export interface SpoolEnqueueBatchOptions extends SpoolEnqueueOptions {
  /** Optional progress callback invoked as items are written to the spool. */
  onProgress?: (progress: { completed: number; total: number; remaining: number }) => void
  /** Optional callback invoked when a new turn is rejected due to spool capacity backpressure. */
  onRejected?: (payload: TelemetryTurnIngestInput, reason: 'spool_full') => void
}

export class SpoolCapacityError extends Error {
  readonly code = 'E_SPOOL_CAPACITY_REACHED'
  constructor(readonly maxEntries: number) {
    super(
      `Spool capacity limit (${maxEntries}) reached; flush pending entries before enqueueing more turns.`
    )
    this.name = 'SpoolCapacityError'
  }
}

/**
 * Atomic disk-backed spool for offline buffering and retries.
 * Each turn is stored as an individual JSON file sorted chronologically by filename.
 * Supports per-upstream delivery tracking so multi-upstream reporting isolates
 * retries and failures across targets without duplicating payloads on disk.
 */
export class DiskSpoolStore {
  private readonly spoolDir: string
  private readonly deadLetterDir: string
  private readonly maxEntries: number

  constructor(options: SpoolStoreOptions) {
    this.spoolDir = options.spoolDir
    this.deadLetterDir = options.deadLetterDir
    this.maxEntries = options.maxEntries ?? DEFAULT_MAX_SPOOL_FILES
  }

  async enqueue(
    payload: TelemetryTurnIngestInput,
    options: SpoolEnqueueOptions = {}
  ): Promise<SpoolEntry> {
    const [entry] = await this.enqueueBatch([payload], options)
    if (!entry) {
      throw new SpoolCapacityError(this.maxEntries)
    }
    return entry
  }

  /**
   * Enqueues a batch of turns with a single directory scan, deduplicating identical turns both
   * against existing spool files and within the batch itself.
   *
   * Enforces `maxEntries` via non-destructive capacity backpressure: unconfirmed entries on disk
   * are NEVER silently deleted. New entries beyond capacity are rejected and reported via
   * `options.onRejected` (and omitted from the returned persisted list).
   */
  async enqueueBatch(
    payloads: readonly TelemetryTurnIngestInput[],
    options: SpoolEnqueueBatchOptions = {}
  ): Promise<SpoolEntry[]> {
    const total = payloads.length
    if (total === 0) {
      return []
    }

    await mkdir(this.spoolDir, { recursive: true, mode: 0o700 })

    const initialDeliveries = buildInitialDeliveries(options)
    const existingFiles = await this.listFiles()
    const existingByHash = new Map<string, string[]>()
    const addHashIndex = (hash: string, file: string) => {
      const list = existingByHash.get(hash)
      if (!list) existingByHash.set(hash, [file])
      else if (!list.includes(file)) list.push(file)
    }
    const removeHashIndex = (file: string) => {
      const match = SPOOL_HASH_RE.exec(file)
      if (!match?.[1]) return
      const list = existingByHash.get(match[1])
      if (!list) return
      const idx = list.indexOf(file)
      if (idx >= 0) list.splice(idx, 1)
      if (list.length === 0) existingByHash.delete(match[1])
    }
    for (const file of existingFiles) {
      const match = SPOOL_HASH_RE.exec(file)
      if (match?.[1]) {
        addHashIndex(match[1], file)
      }
    }

    const hasCap = Number.isFinite(this.maxEntries) && this.maxEntries > 0
    let activeFileCount = existingFiles.length
    let reclaimedOnce = false
    const touchedFiles = new Set<string>()

    const results: SpoolEntry[] = []
    let processedCount = 0
    // Only independent new files can be written in parallel. Drain before
    // reading an existing hash, which may be a duplicate from this window.
    const writes: SpoolEntry[] = []
    const drain = async () => {
      if (!writes.length) return
      const settled = await Promise.allSettled(
        writes.map((entry) => this.writeAtomic(path.join(this.spoolDir, entry.id + '.json'), entry))
      )
      for (const item of settled) if (item.status === 'rejected') throw item.reason
      for (const entry of writes) {
        results.push(entry)
        processedCount += 1
        emitBatchProgress(options.onProgress, processedCount, total)
      }
      writes.length = 0
    }
    // Filenames are replayed lexically. Use the input position as a tie-breaker
    // when several parallel writes share a timestamp. Keep the 16-hex hash suffix.
    const now = new Date()
    const stamp = now.getTime().toString().padStart(14, '0')

    for (const [idx, raw] of payloads.entries()) {
      const payload = options.sanitize ? sanitizeTurnPayload(raw) : raw
      const hash = computeTurnHash(payload)
      const candidateHashes = new Set<string>([hash, computeLegacyTurnHash(payload)])
      if (options.sanitize) {
        candidateHashes.add(computeTurnHash(raw))
        candidateHashes.add(computeLegacyTurnHash(raw))
      }

      const candidateFiles: string[] = []
      const seenCandidate = new Set<string>()
      for (const h of candidateHashes) {
        for (const file of existingByHash.get(h) ?? []) {
          if (!seenCandidate.has(file)) {
            seenCandidate.add(file)
            candidateFiles.push(file)
          }
        }
      }

      let matchedExisting: { entry: SpoolEntry; filename: string } | null = null
      if (candidateFiles.length > 0) {
        await drain()
        for (const candidateFile of candidateFiles) {
          const existing = await this.readEntryFile(candidateFile)
          if (existing && sameTurnIdentity(existing.payload, payload, options.sanitize ? raw : undefined)) {
            matchedExisting = { entry: existing, filename: candidateFile }
            break
          }
        }
      }

      if (matchedExisting) {
        const { entry: existing, filename: existingFilename } = matchedExisting
        // A rescan can recover the missing tail before an old queued turn is sent.
        const previous = existing.payload
        let changed = false
        if (
          previous.requests.length === LEGACY_TURN_REQUEST_LIMIT &&
          payload.requests.length > previous.requests.length &&
          previous.harness === payload.harness &&
          previous.sessionId === payload.sessionId &&
          previous.turnId === payload.turnId &&
          previous.requests.every(
            (req, i) => req.requestId && req.requestId === payload.requests[i]?.requestId
          )
        ) {
          existing.payload = payload
          changed = true
        }
        if (initialDeliveries && existing.deliveries) {
          for (const [name, state] of Object.entries(initialDeliveries)) {
            if (!existing.deliveries[name]) {
              existing.deliveries[name] = state
              changed = true
            }
          }
        }
        if (changed) await this.updateEntry(existing)
        touchedFiles.add(existingFilename)
        addHashIndex(hash, existingFilename)
        results.push(existing)
        processedCount += 1
        emitBatchProgress(options.onProgress, processedCount, total)
        continue
      }

      if (hasCap && activeFileCount >= this.maxEntries) {
        await drain()
        if (!reclaimedOnce) {
          reclaimedOnce = true
          const reclaimed = await this.reclaimResolvedFiles(touchedFiles)
          for (const file of reclaimed) {
            removeHashIndex(file)
            activeFileCount -= 1
          }
        }
        if (activeFileCount >= this.maxEntries) {
          options.onRejected?.(payload, 'spool_full')
          processedCount += 1
          emitBatchProgress(options.onProgress, processedCount, total)
          continue
        }
      }

      const id =
        total === 1 ? `${stamp}-${hash}` : `${stamp}-${String(idx).padStart(10, '0')}-${hash}`
      const filename = `${id}.json`
      const entry: SpoolEntry = {
        id,
        harness: payload.harness,
        createdAt: now.toISOString(),
        attempts: 0,
        ...(initialDeliveries ? { deliveries: cloneDeliveries(initialDeliveries) } : {}),
        payload,
      }

      writes.push(entry)
      touchedFiles.add(filename)
      addHashIndex(hash, filename)
      activeFileCount += 1
      if (writes.length === SPOOL_IO_WIDTH) await drain()
    }
    await drain()

    return results
  }

  /** Ordered file snapshots with bounded reads, including on a large offline backlog. */
  async *entries(): AsyncGenerator<SpoolEntry> {
    const reads = orderedMap(await this.listFiles(), SPOOL_IO_WIDTH, (file) =>
      this.readEntryFile(file)
    )
    for await (const entry of reads) if (entry) yield entry
  }

  async list(): Promise<SpoolEntry[]> {
    const entries: SpoolEntry[] = []
    for await (const entry of this.entries()) entries.push(entry)
    return entries
  }

  async count(): Promise<number> {
    const files = await this.listFiles()
    return files.length
  }

  /**
   * Counts pending spooled turns per upstream name.
   * Legacy entries without an explicit `deliveries` map count as pending for every upstream.
   */
  async countPendingByUpstream(upstreamNames: readonly string[]): Promise<Record<string, number>> {
    const counts: Record<string, number> = {}
    for (const name of upstreamNames) {
      counts[name] = 0
    }
    if (upstreamNames.length === 0) return counts

    for await (const entry of this.entries()) {
      for (const name of upstreamNames) {
        if (isPendingForUpstream(entry, name)) {
          counts[name] = (counts[name] ?? 0) + 1
        }
      }
    }
    return counts
  }

  // A rate limit applies to the whole upstream, including new files and the next CLI process.
  // Keep this separate from the *.json turn queue and from payload failure counts.
  private retryPath(upstream: string): string {
    const key = crypto.createHash('sha256').update(upstream).digest('hex').slice(0, 16)
    return path.join(this.spoolDir, '.retry-after-' + key)
  }

  async isRateLimited(upstream: string): Promise<boolean> {
    const raw = await readFile(this.retryPath(upstream), 'utf8').catch(() => '')
    const delay = Number(raw) - Date.now()
    return delay > 0 && delay <= 3_600_000
  }

  async deferUpstream(upstream: string, delayMs: number): Promise<void> {
    const jitter = Math.floor(Math.random() * 250)
    const delay = Math.min(3_600_000, Math.max(0, delayMs) + jitter)
    await this.writeAtomicRaw(this.retryPath(upstream), Date.now() + delay)
  }

  async updateEntry(entry: SpoolEntry): Promise<SpoolEntry> {
    await this.writeAtomic(path.join(this.spoolDir, `${entry.id}.json`), entry)
    return entry
  }

  /** Commit the spool first. An interrupted repair can safely reuse it on the next run. */
  async commitDeadLetterRepair(
    entry: SpoolEntry,
    file: string,
    original: string,
    remaining?: SpoolEntry
  ): Promise<void> {
    if (!isSafeSpoolId(entry.id) || path.basename(file) !== file || !file.endsWith('.json')) {
      throw new Error('Invalid spool or dead-letter filename.')
    }
    const source = path.join(this.deadLetterDir, file)
    await mkdir(this.spoolDir, { recursive: true, mode: 0o700 })
    await this.updateEntry(entry)
    // A concurrent reporter may have archived a more recent failure under the same name.
    if ((await readFile(source, 'utf8')) !== original) {
      throw new Error('The dead-letter file changed during repair. Inspect it again.')
    }
    if (remaining) {
      await this.writeAtomic(source, remaining)
    } else {
      await unlink(source)
    }
  }

  async updateAttempt(entry: SpoolEntry, errorMessage: string): Promise<SpoolEntry> {
    const updated: SpoolEntry = {
      ...entry,
      attempts: entry.attempts + 1,
      lastAttemptAt: new Date().toISOString(),
      lastError: errorMessage.slice(0, 500),
    }
    await this.writeAtomic(path.join(this.spoolDir, `${entry.id}.json`), updated)
    return updated
  }

  async remove(id: string): Promise<void> {
    await unlink(path.join(this.spoolDir, `${id}.json`)).catch(() => undefined)
  }

  async moveToDeadLetter(entry: SpoolEntry, reason: string): Promise<void> {
    await mkdir(this.deadLetterDir, { recursive: true, mode: 0o700 })
    const failed: SpoolEntry = {
      ...entry,
      attempts: entry.attempts + 1,
      lastAttemptAt: new Date().toISOString(),
      lastError: reason.slice(0, 500),
    }
    await this.writeAtomic(path.join(this.deadLetterDir, `${entry.id}.json`), failed)
    await this.remove(entry.id)
  }

  /**
   * Writes a per-upstream dead-letter record without deleting the active spool entry,
   * allowing sibling upstreams to finish delivering the same turn independently.
   */
  async writeDeadLetterForUpstream(
    entry: SpoolEntry,
    upstreamName: string,
    reason: string,
    useSuffix = true
  ): Promise<void> {
    await mkdir(this.deadLetterDir, { recursive: true, mode: 0o700 })
    const safeName = upstreamName.replace(/[^a-zA-Z0-9._-]/g, '_')
    const filename = useSuffix ? `${entry.id}.${safeName}.json` : `${entry.id}.json`
    const payload = {
      ...entry,
      failedUpstream: upstreamName,
      lastAttemptAt: new Date().toISOString(),
      lastError: reason.slice(0, 500),
    }
    await this.writeAtomicRaw(path.join(this.deadLetterDir, filename), payload)
  }

  private async listFiles(): Promise<string[]> {
    try {
      const entries = await readdir(this.spoolDir)
      return entries.filter((name) => name.endsWith('.json')).sort()
    } catch {
      return []
    }
  }

  private async readEntryFile(filename: string): Promise<SpoolEntry | null> {
    try {
      const raw = await readFile(path.join(this.spoolDir, filename), 'utf8')
      const parsed = JSON.parse(raw) as SpoolEntry
      if (!parsed || typeof parsed !== 'object' || !parsed.id || !parsed.payload) {
        return null
      }
      return parsed
    } catch {
      return null
    }
  }

  private async writeAtomic(filePath: string, data: SpoolEntry): Promise<void> {
    await this.writeAtomicRaw(filePath, data)
  }

  private async writeAtomicRaw(filePath: string, data: unknown): Promise<void> {
    const tempPath = `${filePath}.${process.pid}.${crypto.randomBytes(4).toString('hex')}.tmp`
    try {
      await writeFile(tempPath, `${JSON.stringify(data)}\n`, { encoding: 'utf8', mode: 0o600 })
      await rename(tempPath, filePath)
    } catch (error) {
      await unlink(tempPath).catch(() => undefined)
      throw error
    }
  }

  /**
   * Reclaims ONLY files whose per-upstream delivery map explicitly shows zero pending targets.
   * Never deletes unconfirmed entries or legacy entries without explicit delivery state.
   */
  private async reclaimResolvedFiles(protectedFiles: ReadonlySet<string>): Promise<string[]> {
    const files = await this.listFiles()
    const reclaimed: string[] = []
    for (const file of files) {
      if (protectedFiles.has(file)) continue
      const entry = await this.readEntryFile(file)
      if (!entry?.deliveries) continue
      const states = Object.values(entry.deliveries)
      if (states.length === 0 || states.some((state) => state.status === 'pending')) continue
      await unlink(path.join(this.spoolDir, file)).catch(() => undefined)
      reclaimed.push(file)
    }
    return reclaimed
  }
}

export function isSafeSpoolId(id: unknown): id is string {
  return typeof id === 'string' && /^[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,180}$/.test(id)
}

/** Unambiguous tuple hash for `(harness, sessionId, turnId)`. */
export function computeTurnHash(payload: TelemetryTurnIngestInput): string {
  return crypto
    .createHash('sha256')
    .update(JSON.stringify([payload.harness, payload.sessionId, payload.turnId]))
    .digest('hex')
    .slice(0, 16)
}

/** Legacy colon-delimited hash kept strictly for finding pre-upgrade spool files. */
export function computeLegacyTurnHash(payload: TelemetryTurnIngestInput): string {
  return crypto
    .createHash('sha256')
    .update(`${payload.harness}:${payload.sessionId}:${payload.turnId}`)
    .digest('hex')
    .slice(0, 16)
}

function sameTurnIdentity(
  existing: TelemetryTurnIngestInput,
  candidate: TelemetryTurnIngestInput,
  rawCandidate?: TelemetryTurnIngestInput
): boolean {
  if (
    existing.harness === candidate.harness &&
    existing.sessionId === candidate.sessionId &&
    existing.turnId === candidate.turnId
  ) {
    return true
  }
  if (
    rawCandidate &&
    existing.harness === rawCandidate.harness &&
    existing.sessionId === rawCandidate.sessionId &&
    existing.turnId === rawCandidate.turnId
  ) {
    return true
  }
  return false
}

function cloneDeliveries(
  deliveries: Record<string, SpoolTargetDelivery>
): Record<string, SpoolTargetDelivery> {
  const copy: Record<string, SpoolTargetDelivery> = {}
  for (const [name, state] of Object.entries(deliveries)) {
    copy[name] = { ...state }
  }
  return copy
}

function emitBatchProgress(
  onProgress: SpoolEnqueueBatchOptions['onProgress'],
  completed: number,
  total: number
): void {
  onProgress?.({
    completed,
    total,
    remaining: Math.max(0, total - completed),
  })
}

export function isPendingForUpstream(entry: SpoolEntry, upstreamName: string): boolean {
  if (!entry.deliveries) return true
  const state = entry.deliveries[upstreamName]
  return Boolean(state && state.status === 'pending')
}

function buildInitialDeliveries(
  options: SpoolEnqueueOptions
): Record<string, SpoolTargetDelivery> | undefined {
  if (options.deliveries && Object.keys(options.deliveries).length > 0) {
    return { ...options.deliveries }
  }
  if (!options.targetUpstreams || options.targetUpstreams.length === 0) {
    return undefined
  }
  const map: Record<string, SpoolTargetDelivery> = {}
  for (const name of options.targetUpstreams) {
    if (!name) continue
    map[name] = { status: 'pending', attempts: 0 }
  }
  return Object.keys(map).length > 0 ? map : undefined
}
