import { readdir, readFile } from 'node:fs/promises'
import path from 'node:path'
import { isDeepStrictEqual } from 'node:util'
import { TURN_DURATION_SOURCES, type TelemetryTurnIngestInput as Turn } from '@toktaken/shared'
import { sanitizeTurnPayload, toValidIsoTimestamp } from './normalizer.js'
import { computeLegacyTurnHash, computeTurnHash, DiskSpoolStore, isSafeSpoolId } from './spool.js'
import type {
  ReporterPaths,
  ResolvedUpstreamConfig,
  SpoolEntry,
  SpoolTargetDelivery,
} from './types.js'

type DeadLetterOptions = {
  paths: Pick<ReporterPaths, 'spoolDir' | 'deadLetterDir'>
  upstreams: readonly Pick<ResolvedUpstreamConfig, 'name' | 'enabled'>[]
}
type Archive = SpoolEntry & { failedUpstream?: string }

export interface DeadLetterDiagnostic {
  file: string
  targets: string[]
  categories: string[]
  failureReason?: string
  status: 'repairable' | 'unrepairable' | 'repaired' | 'skipped' | 'failed'
  explanation: string
}

export interface DeadLetterReport {
  items: DeadLetterDiagnostic[]
  totalFiles: number
  repairable: number
  unrepairable: number
  repaired: number
  skipped: number
  failed: number
}

export function inspectDeadLetters(options: DeadLetterOptions): Promise<DeadLetterReport> {
  return processDeadLetters(options)
}

export function repairDeadLetters(
  options: DeadLetterOptions & { upstream?: string }
): Promise<DeadLetterReport> {
  return processDeadLetters(options, new DiskSpoolStore(options.paths), options.upstream)
}

async function processDeadLetters(
  { paths, upstreams }: DeadLetterOptions,
  writer?: DiskSpoolStore,
  filter?: string
): Promise<DeadLetterReport> {
  const items: DeadLetterDiagnostic[] = []
  const files = await jsonFiles(paths.deadLetterDir)
  // Only index filenames. Process one payload at a time even for large offline backlogs.
  const activeById = new Set<string>()
  const activeByHash = new Map<string, string[]>()
  const indexActive = (id: string, ...hashes: string[]) => {
    activeById.add(id)
    for (const h of hashes) {
      const list = activeByHash.get(h)
      if (!list) activeByHash.set(h, [id])
      else if (!list.includes(id)) list.push(id)
    }
  }
  if (files.length) {
    for (const file of await jsonFiles(paths.spoolDir)) {
      const id = file.slice(0, -5)
      const hash = /-([0-9a-f]{16})$/.exec(id)?.[1]
      indexActive(id, ...(hash ? [hash] : []))
    }
  }

  for (const file of files) {
    const item: DeadLetterDiagnostic = {
      file,
      targets: [],
      categories: [],
      status: 'unrepairable',
      explanation: '',
    }
    items.push(item)
    try {
      const original = await readFile(path.join(paths.deadLetterDir, file), 'utf8')
      const record = parseRecord(original, item, upstreams)
      const payload = normalizedPayload(record.payload)
      item.categories = classify(record, payload, item)
      const selected = item.targets.filter((name) => filter === undefined || name === filter)
      if (!selected.length) {
        item.status = 'skipped'
        item.explanation = 'Outside the selected upstream.'
        continue
      }
      const hash = computeTurnHash(payload)
      const rawHash = computeTurnHash(record.payload)
      const legacyHash = computeLegacyTurnHash(payload)
      const legacyRawHash = computeLegacyTurnHash(record.payload)
      let existing: SpoolEntry | undefined
      if (activeById.has(record.id)) {
        existing = await readActive(paths.spoolDir, record.id, payload, true)
      } else {
        const candidateIds = new Set<string>()
        for (const h of [hash, rawHash, legacyHash, legacyRawHash]) {
          for (const cid of activeByHash.get(h) ?? []) candidateIds.add(cid)
        }
        for (const cid of candidateIds) {
          const matched = await readActive(paths.spoolDir, cid, payload, false)
          if (matched) {
            existing = matched
            break
          }
        }
      }
      item.status = 'repairable'
      if (!writer) continue
      const entry = mergeEntry(existing, record, payload, selected, upstreams)

      // A legacy archive may cover several dropped targets in a single file.
      // Retain the original payload and the unselected failures atomically.
      const partial = selected.length !== item.targets.length
      const remaining = partial
        ? {
            ...record,
            deliveries: Object.fromEntries(
              Object.entries(record.deliveries!).filter(([name]) => !selected.includes(name))
            ),
          }
        : undefined
      // Even if cleanup fails after the write, subsequent archives must re-read
      // this spool file before merging another target into the same turn.
      indexActive(entry.id, hash, rawHash, legacyHash, legacyRawHash)
      await writer.commitDeadLetterRepair(entry, file, original, remaining)
      item.status = 'repaired'
      item.explanation = partial
        ? `Restored ${selected.join(', ')}. Other failures remain archived.`
        : existing
          ? 'Merged with the existing spool entry.'
          : 'Restored to the spool.'
    } catch (error) {
      if (error instanceof InvalidRecord) {
        item.categories.push(error.category)
        item.explanation = error.message
      } else {
        item.status = item.status === 'repairable' ? 'failed' : 'unrepairable'
        item.categories.push(item.status === 'failed' ? 'repair-failed' : 'unreadable')
        item.explanation = error instanceof Error ? error.message : 'File operation failed.'
      }
    }
  }

  const count = (status: DeadLetterDiagnostic['status']) =>
    items.filter((i) => i.status === status).length
  const unrepairable = count('unrepairable')
  return {
    items,
    totalFiles: items.length,
    repairable: items.length - unrepairable,
    unrepairable,
    repaired: count('repaired'),
    skipped: count('skipped'),
    failed: count('failed'),
  }
}

async function jsonFiles(dir: string): Promise<string[]> {
  try {
    const entries = await readdir(dir, { withFileTypes: true })
    return entries
      .filter((e) => e.isFile() && e.name.endsWith('.json'))
      .map((e) => e.name)
      .sort()
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return []
    throw error
  }
}

class InvalidRecord extends Error {
  constructor(
    readonly category: string,
    message: string
  ) {
    super(message)
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function validateDeliveries(deliveries: unknown): void {
  if (deliveries === undefined) return
  if (
    !isObject(deliveries) ||
    !Object.values(deliveries).every(
      (state) =>
        isObject(state) &&
        typeof state.status === 'string' &&
        ['pending', 'sent', 'duplicate', 'dropped'].includes(state.status) &&
        validCount(state.attempts)
    )
  ) {
    throw new InvalidRecord('invalid-deliveries', 'Cannot preserve malformed delivery states.')
  }
}

function parseRecord(
  original: string,
  item: DeadLetterDiagnostic,
  upstreams: DeadLetterOptions['upstreams']
): Archive {
  let parsed: unknown
  try {
    parsed = JSON.parse(original)
  } catch {
    throw new InvalidRecord('corrupt-json', 'Malformed or truncated JSON.')
  }
  if (!isObject(parsed)) throw new InvalidRecord('invalid-record', 'Expected a JSON object.')
  if (typeof parsed.lastError === 'string') item.failureReason = parsed.lastError
  if (typeof parsed.failedUpstream === 'string') item.targets = [parsed.failedUpstream]
  if (!isObject(parsed.payload))
    throw new InvalidRecord('missing-payload', 'Missing payload object.')
  if (!isSafeSpoolId(parsed.id))
    throw new InvalidRecord('invalid-record', 'Missing or unsafe spool ID.')
  validateDeliveries(parsed.deliveries)
  const record = parsed as unknown as Archive
  const states = Object.entries(record.deliveries ?? {})
  if (record.failedUpstream !== undefined) {
    if (typeof record.failedUpstream !== 'string' || !record.failedUpstream.trim()) {
      throw new InvalidRecord('invalid-record', 'Invalid failedUpstream field.')
    }
  } else if (item.file.startsWith(record.id + '.') && item.file !== record.id + '.json') {
    // Configured names are filename-safe and can themselves contain dots.
    item.targets = [item.file.slice(record.id.length + 1, -5)]
  } else if (states.length) {
    item.targets = states.filter(([, s]) => s.status === 'dropped').map(([name]) => name)
    const pending = states.filter(([, s]) => s.status === 'pending')
    if (!item.targets.length && pending.length === 1) item.targets = [pending[0]![0]]
  } else if (upstreams.length === 1) {
    item.targets = [upstreams[0]!.name]
  }
  if (!item.targets.length) {
    throw new InvalidRecord(
      'ambiguous-upstream',
      'Cannot identify a failed target without guessing.'
    )
  }
  for (const name of item.targets) {
    const state = record.deliveries?.[name]
    if (!item.failureReason && typeof state?.lastError === 'string')
      item.failureReason = state.lastError
    if (state?.status === 'sent' || state?.status === 'duplicate') {
      throw new InvalidRecord('already-delivered', `Upstream "${name}" already confirmed delivery.`)
    }
    const target = upstreams.find((u) => u.name === name)
    if (!target)
      throw new InvalidRecord('unconfigured-upstream', `Upstream "${name}" is not configured.`)
    if (!target.enabled)
      throw new InvalidRecord('disabled-upstream', `Upstream "${name}" is disabled.`)
  }
  return record
}

function validCount(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
}

function validUsage(value: unknown): boolean {
  if (!isObject(value) || !validCount(value.inputTokens) || !validCount(value.outputTokens))
    return false
  for (const key of ['cacheReadTokens', 'cacheWriteTokens', 'reasoningTokens']) {
    if (value[key] !== undefined && !validCount(value[key])) return false
  }
  const tiers = value.cacheWriteTiers
  return (
    tiers === undefined ||
    (Array.isArray(tiers) &&
      tiers.every(
        (tier) =>
          isObject(tier) &&
          validCount(tier.ttlSeconds) &&
          tier.ttlSeconds > 0 &&
          validCount(tier.tokens)
      ))
  )
}

function validId(value: unknown): boolean {
  return typeof value === 'string' && value.trim().length > 0
}

// Legacy dead letters can contain timings rejected by signed 32-bit storage.
// Keep that compatibility rule local to recovery, including for otherwise valid long durations.
const MAX_LEGACY_MS = 2_147_483_647
function normalizedPayload(raw: Turn): Turn {
  for (const key of ['sessionId', 'turnId', 'harness'] as const) {
    if (!validId(raw[key])) {
      throw new InvalidRecord('invalid-identity', `Missing or invalid ${key}.`)
    }
  }
  if (raw.parentTurnId !== undefined && !validId(raw.parentTurnId)) {
    throw new InvalidRecord('invalid-identity', 'Invalid parentTurnId.')
  }
  if (!Array.isArray(raw.requests) || !raw.requests.length) {
    throw new InvalidRecord('empty-requests', 'Missing or empty requests array.')
  }
  if (typeof raw.endedAt !== 'string' || !toValidIsoTimestamp(raw.endedAt)) {
    throw new InvalidRecord('invalid-payload', 'Cannot recover the original turn end time.')
  }
  for (const [index, req] of raw.requests.entries()) {
    if (!req || !validUsage(req.usage)) {
      throw new InvalidRecord('invalid-usage', `Request ${index + 1} has invalid token usage.`)
    }
    if (req.requestId !== undefined && !validId(req.requestId)) {
      throw new InvalidRecord('invalid-identity', `Request ${index + 1} has an invalid requestId.`)
    }
    if (
      typeof req.model !== 'string' ||
      !req.model.trim() ||
      !['main', 'subagent', 'compact', 'other'].includes(req.type) ||
      (req.status !== undefined &&
        !['ok', 'error', 'rate_limited', 'timeout', 'cancelled'].includes(req.status)) ||
      (req.stopReason !== undefined &&
        !['end_turn', 'tool_use', 'max_tokens', 'stop_sequence', 'error', 'other'].includes(
          req.stopReason
        )) ||
      (req.streaming !== undefined && typeof req.streaming !== 'boolean')
    ) {
      throw new InvalidRecord('invalid-payload', `Request ${index + 1} has invalid metadata.`)
    }
  }
  if (
    (raw.status !== undefined &&
      !['completed', 'error', 'cancelled', 'max_steps'].includes(raw.status)) ||
    (raw.durationSource != null && !TURN_DURATION_SOURCES.includes(raw.durationSource))
  ) {
    throw new InvalidRecord('invalid-payload', 'Invalid turn status or duration source.')
  }
  let payload: Turn
  try {
    payload = sanitizeTurnPayload(raw)
  } catch {
    throw new InvalidRecord('invalid-payload', 'Cannot normalize the recorded payload.')
  }
  if (raw.durationMs > MAX_LEGACY_MS) {
    payload.durationMs = 0
    payload.durationSource = 'unknown'
  }
  for (const req of payload.requests) {
    if (!validUsage(req.usage)) {
      throw new InvalidRecord(
        'invalid-usage',
        'Normalized token usage exceeds the safe integer range.'
      )
    }
    if (req.durationMs > MAX_LEGACY_MS) req.durationMs = 0
    if (req.ttftMs != null && req.ttftMs > MAX_LEGACY_MS) req.ttftMs = null
  }
  return payload
}

function containsNul(value: unknown): boolean {
  if (typeof value === 'string') return value.includes('\0')
  if (Array.isArray(value)) return value.some(containsNul)
  return (
    isObject(value) &&
    Object.entries(value).some(([key, v]) => key.includes('\0') || containsNul(v))
  )
}

function classify(record: Archive, payload: Turn, item: DeadLetterDiagnostic): string[] {
  const raw = record.payload
  const categories: string[] = []
  if (containsNul(raw)) categories.push('legacy-nul')
  const invalidTime = (ms: unknown) => ms != null && (!validCount(ms) || ms > MAX_LEGACY_MS)
  if (
    invalidTime(raw.durationMs) ||
    raw.requests.some((req) => invalidTime(req.durationMs) || invalidTime(req.ttftMs))
  )
    categories.push('out-of-range-timing')
  if (!isDeepStrictEqual(raw, payload)) categories.push('sanitizable-payload')
  const reason = item.failureReason ?? ''
  // Reporter retries isolated server failures up to 20 times. A dropped
  // validation failure alone does not indicate exhaustion.
  if (
    item.targets.some((name) => (record.deliveries?.[name]?.attempts ?? record.attempts) >= 20) ||
    /retr(?:y|ies).*exhausted/i.test(reason)
  ) {
    categories.push('retry-exhausted')
  } else if (/timeout|timed out|network|transient|HTTP_5\d\d|ECONN/i.test(reason)) {
    categories.push('transient-failure')
  } else {
    categories.push('previous-failure')
  }
  return categories
}

async function readActive(
  dir: string,
  id: string,
  payload: Turn,
  strictMatch: boolean
): Promise<SpoolEntry | undefined> {
  const content = await readFile(path.join(dir, id + '.json'), 'utf8')
  try {
    const entry = JSON.parse(content) as SpoolEntry
    if (!isSafeSpoolId(id) || entry.id !== id) throw new Error()
    validateDeliveries(entry.deliveries)
    const current = normalizedPayload(entry.payload)
    if (
      current.sessionId !== payload.sessionId ||
      current.turnId !== payload.turnId ||
      current.harness !== payload.harness
    ) {
      if (!strictMatch) return undefined
      throw new Error()
    }
    return { ...entry, payload: current }
  } catch {
    throw new InvalidRecord(
      'spool-conflict',
      'The matching spool file is invalid or belongs to another turn.'
    )
  }
}

function mergeEntry(
  existing: SpoolEntry | undefined,
  record: Archive,
  payload: Turn,
  selected: string[],
  upstreams: DeadLetterOptions['upstreams']
): SpoolEntry {
  const deliveries: Record<string, SpoolTargetDelivery> = Object.create(null)
  if (existing && !existing.deliveries) {
    // Legacy active entries implicitly targeted every enabled upstream.
    for (const u of upstreams) {
      if (u.enabled) deliveries[u.name] = { status: 'pending', attempts: existing.attempts }
    }
  }
  // A dead-letter snapshot may predate sibling acknowledgements. Never resurrect
  // pending siblings from the archive. The active spool has the latest state.
  for (const [name, state] of Object.entries(record.deliveries ?? {})) {
    if (state.status !== 'pending') deliveries[name] = state
  }
  Object.assign(deliveries, existing?.deliveries)
  for (const name of selected) {
    const status = deliveries[name]?.status
    if (status !== 'sent' && status !== 'duplicate')
      deliveries[name] = { status: 'pending', attempts: 0 }
  }
  return existing
    ? { ...existing, deliveries }
    : {
        id: record.id,
        harness: payload.harness,
        createdAt: typeof record.createdAt === 'string' ? record.createdAt : payload.endedAt,
        attempts: 0,
        payload,
        deliveries,
      }
}
