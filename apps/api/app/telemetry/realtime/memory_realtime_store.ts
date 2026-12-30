import {
  nanoUsdToUsd,
  REALTIME_RETENTION_MINUTES,
  REALTIME_WINDOW_MINUTES,
  type OverviewRealtimeMinutePoint,
  type OverviewRealtimeRankingItem,
  type OverviewRealtimeResponse,
  type TelemetryRealtimeIngestInput,
  type TelemetryTurnIngestRecord,
} from '@toktaken/shared'
import type { AuthenticatedDeviceContext } from '#dtos/device_dto'
import type ModelPricingService from '#services/model_pricing_service'
import {
  formatProjectRankingLabel,
  normalizeProjectRankingKey,
} from '#services/realtime_ranking_aggregator'
import type {
  RealtimeSeedRecord,
  TelemetryStoreContract,
} from '#telemetry/contracts/telemetry_store_contract'
import {
  RealtimeTelemetryStoreContract,
  type RealtimeDeviceLabel,
  type RealtimeMemberLabel,
  type RealtimePulseEntry,
  type RealtimeUsersDirtyListener,
} from '#telemetry/realtime/realtime_store_contract'

const MINUTE_MS = 60_000
const RETENTION_MS = REALTIME_RETENTION_MINUTES * MINUTE_MS
const FUTURE_CLAMP_TOLERANCE_MS = 2 * MINUTE_MS
const DEFAULT_SWEEP_INTERVAL_MS = 60_000

interface MinuteTotalsAccumulator {
  totalTokens: number
  costNanoUsd: number
  requestCount: number
}

interface EntityMinuteAccumulator {
  totalTokens: number
  costNanoUsd: number
}

export interface MemoryRealtimeStoreOptions {
  /** Sweep timer interval in ms. Pass 0 to disable background timer in pure unit tests. */
  sweepIntervalMs?: number
}

/**
 * In-memory 35-minute ephemeral request store indexed by
 * `ownerUserId -> Map<"${deviceId}\0${requestId}", RealtimePulseEntry>`.
 */
export default class MemoryRealtimeTelemetryStore extends RealtimeTelemetryStoreContract {
  readonly #entriesByUser = new Map<number, Map<string, RealtimePulseEntry>>()
  readonly #dirtyListeners = new Set<RealtimeUsersDirtyListener>()
  #sweepTimer: ReturnType<typeof setInterval> | null = null
  #hydrated = false
  #hydrationPromise: Promise<void> | null = null
  #hydrationGeneration = 0
  readonly #evictedDevicesDuringHydration = new Set<string>()
  readonly #evictedUsersDuringHydration = new Set<number>()

  constructor(
    private readonly modelPricingService: ModelPricingService,
    options: MemoryRealtimeStoreOptions = {}
  ) {
    super()
    const sweepIntervalMs = options.sweepIntervalMs ?? DEFAULT_SWEEP_INTERVAL_MS
    if (sweepIntervalMs > 0) {
      const timer = setInterval(() => {
        this.sweep()
      }, sweepIntervalMs)
      timer.unref?.()
      this.#sweepTimer = timer
    }
  }

  ingestRealtime(
    input: TelemetryRealtimeIngestInput,
    device: AuthenticatedDeviceContext,
    nowMs = Date.now()
  ): number {
    const projectId = input.projectId ?? null
    const harness = normalizeOptionalString(input.harness)
    let userEntries = this.#entriesByUser.get(device.ownerUserId)
    let acceptedCount = 0
    let visibleChange = false

    for (const item of input.requests) {
      const requestId = item.requestId.trim()
      const model = item.model.trim()
      if (!requestId || !model) {
        continue
      }

      const occurredAtMs = resolveOccurredAtMs(item.occurredAt, nowMs)
      if (occurredAtMs === null) {
        continue
      }

      const inputTokens = toNonNegativeInt(item.inputTokens)
      const outputTokens = toNonNegativeInt(item.outputTokens)
      const cacheReadTokens = toNonNegativeInt(item.cacheReadTokens ?? 0)
      const cacheWriteTokens = toNonNegativeInt(item.cacheWriteTokens ?? 0)
      const totalTokens = inputTokens + outputTokens + cacheReadTokens + cacheWriteTokens
      const { costNanoUsd } = this.modelPricingService.estimateUsageCostNano(model, {
        inputTokens,
        outputTokens,
        cacheReadTokens,
        cacheWriteTokens,
      })

      if (!userEntries) {
        userEntries = new Map<string, RealtimePulseEntry>()
        this.#entriesByUser.set(device.ownerUserId, userEntries)
      }

      const key = buildEntryKey(device.deviceId, requestId)
      const existing = userEntries.get(key)
      if (existing?.authoritative) {
        continue
      }

      userEntries.set(key, {
        deviceId: device.deviceId,
        ownerUserId: device.ownerUserId,
        requestId,
        occurredAtMs,
        minuteBucketMs: floorToMinuteMs(occurredAtMs),
        projectId,
        ...(harness ? { harness } : {}),
        model,
        totalTokens,
        costNanoUsd,
        authoritative: false,
      })
      if (inWindow(occurredAtMs, nowMs) || (existing && inWindow(existing.occurredAtMs, nowMs)))
        visibleChange = true
      acceptedCount += 1
    }

    if (visibleChange) {
      this.#notifyUsersDirty(new Set([device.ownerUserId]))
    }

    return acceptedCount
  }

  syncFromTurnRecords(records: readonly TelemetryTurnIngestRecord[], nowMs = Date.now()): void {
    const dirtyUsers = new Set<number>()

    for (const record of records) {
      for (const req of record.requests) {
        const requestId = req.requestId.trim()
        const model = req.model.trim()
        if (!requestId || !model) {
          continue
        }

        const occurredAtMs = resolveOccurredAtMs(req.occurredAt, nowMs)
        if (occurredAtMs === null || !inWindow(occurredAtMs, nowMs)) {
          continue
        }

        let userEntries = this.#entriesByUser.get(req.ownerUserId)
        if (!userEntries) {
          userEntries = new Map<string, RealtimePulseEntry>()
          this.#entriesByUser.set(req.ownerUserId, userEntries)
        }

        const harness = normalizeOptionalString(req.harness)
        const key = buildEntryKey(req.deviceId, requestId)
        userEntries.set(key, {
          deviceId: req.deviceId,
          ownerUserId: req.ownerUserId,
          requestId,
          occurredAtMs,
          minuteBucketMs: floorToMinuteMs(occurredAtMs),
          projectId: req.projectId,
          ...(harness ? { harness } : {}),
          model,
          totalTokens: toNonNegativeInt(req.usage.totalTokens),
          costNanoUsd: toNonNegativeInt(req.costNanoUsd),
          authoritative: true,
        })
        dirtyUsers.add(req.ownerUserId)
      }
    }

    if (dirtyUsers.size > 0) {
      this.#notifyUsersDirty(dirtyUsers)
    }
  }

  evictByDevice(deviceId: string): void {
    if (!deviceId) {
      return
    }

    if (this.#hydrationPromise !== null) {
      this.#evictedDevicesDuringHydration.add(deviceId)
    }

    const dirtyUsers = new Set<number>()
    for (const [ownerUserId, userEntries] of this.#entriesByUser.entries()) {
      let removedForUser = false
      for (const [key, entry] of userEntries.entries()) {
        if (entry.deviceId === deviceId) {
          userEntries.delete(key)
          removedForUser = true
        }
      }

      if (removedForUser) {
        dirtyUsers.add(ownerUserId)
        if (userEntries.size === 0) {
          this.#entriesByUser.delete(ownerUserId)
        }
      }
    }

    if (dirtyUsers.size > 0) {
      this.#notifyUsersDirty(dirtyUsers)
    }
  }

  evictByUser(userId: number): void {
    if (this.#hydrationPromise !== null) {
      this.#evictedUsersDuringHydration.add(userId)
    }

    const existing = this.#entriesByUser.get(userId)
    if (!existing || existing.size === 0) {
      this.#entriesByUser.delete(userId)
      return
    }

    this.#entriesByUser.delete(userId)
    this.#notifyUsersDirty(new Set([userId]))
  }

  seedRequests(seeds: readonly RealtimeSeedRecord[], nowMs = Date.now()): void {
    for (const seed of seeds) {
      const requestId = seed.requestId.trim()
      const model = seed.model.trim()
      if (!seed.deviceId || !requestId || !model || seed.ownerUserId <= 0) {
        continue
      }

      const occurredAtMs = resolveOccurredAtMs(seed.occurredAt, nowMs)
      if (occurredAtMs === null) {
        continue
      }

      let userEntries = this.#entriesByUser.get(seed.ownerUserId)
      if (!userEntries) {
        userEntries = new Map<string, RealtimePulseEntry>()
        this.#entriesByUser.set(seed.ownerUserId, userEntries)
      }

      const key = buildEntryKey(seed.deviceId, requestId)
      if (userEntries.has(key)) {
        continue
      }

      const harness = normalizeOptionalString(seed.harness ?? undefined)
      userEntries.set(key, {
        deviceId: seed.deviceId,
        ownerUserId: seed.ownerUserId,
        requestId,
        occurredAtMs,
        minuteBucketMs: floorToMinuteMs(occurredAtMs),
        projectId: seed.projectId,
        ...(harness ? { harness } : {}),
        model,
        totalTokens: toNonNegativeInt(seed.totalTokens),
        costNanoUsd: toNonNegativeInt(seed.costNanoUsd),
        authoritative: true,
      })
    }
  }

  async ensureHydrated(telemetryStore: TelemetryStoreContract, nowMs = Date.now()): Promise<void> {
    if (this.#hydrated) {
      return
    }

    if (this.#hydrationPromise !== null) {
      return this.#hydrationPromise
    }

    const generation = ++this.#hydrationGeneration
    this.#evictedDevicesDuringHydration.clear()
    this.#evictedUsersDuringHydration.clear()

    const sinceIso = new Date(nowMs - RETENTION_MS).toISOString()
    const promise = telemetryStore
      .queryRecentRealtimeSeeds(sinceIso)
      .then((seeds) => {
        if (this.#hydrationGeneration !== generation) {
          return
        }
        const filteredSeeds =
          this.#evictedDevicesDuringHydration.size > 0 || this.#evictedUsersDuringHydration.size > 0
            ? seeds.filter(
                (seed) =>
                  !this.#evictedDevicesDuringHydration.has(seed.deviceId) &&
                  !this.#evictedUsersDuringHydration.has(seed.ownerUserId)
              )
            : seeds
        this.seedRequests(filteredSeeds, nowMs)
        this.#hydrated = true
      })
      .finally(() => {
        if (this.#hydrationGeneration === generation) {
          this.#evictedDevicesDuringHydration.clear()
          this.#evictedUsersDuringHydration.clear()
        }
        if (this.#hydrationPromise === promise) {
          this.#hydrationPromise = null
        }
      })

    this.#hydrationPromise = promise
    return promise
  }

  buildPersonalSnapshot(
    userId: number,
    devices: ReadonlyArray<RealtimeDeviceLabel>,
    nowMs = Date.now()
  ): OverviewRealtimeResponse {
    const deviceNameById = new Map<string, string>(
      devices.map((device) => [device.id, device.name])
    )
    const entries = this.#collectWindowEntries([userId], nowMs)

    return this.#buildSnapshotFromEntries(entries, nowMs, {
      mode: 'personal',
      resolveDeviceLabel: (deviceId) =>
        deviceNameById.get(deviceId) ?? formatFallbackDeviceName(deviceId),
    })
  }

  buildOrganizationSnapshot(
    members: ReadonlyArray<RealtimeMemberLabel>,
    nowMs = Date.now()
  ): OverviewRealtimeResponse {
    const memberNameById = new Map<string, string>(
      members.map((member) => [String(member.userId), member.displayName])
    )
    const memberUserIds = members.map((member) => member.userId)
    const entries = this.#collectWindowEntries(memberUserIds, nowMs)

    return this.#buildSnapshotFromEntries(entries, nowMs, {
      mode: 'organization',
      resolveMemberLabel: (ownerUserIdKey) =>
        memberNameById.get(ownerUserIdKey) ?? `成员 #${ownerUserIdKey}`,
    })
  }

  onUsersDirty(listener: RealtimeUsersDirtyListener): () => void {
    this.#dirtyListeners.add(listener)
    return () => {
      this.#dirtyListeners.delete(listener)
    }
  }

  sweep(nowMs = Date.now()): number {
    const cutoffMs = nowMs - RETENTION_MS
    let evicted = 0

    for (const [ownerUserId, userEntries] of this.#entriesByUser.entries()) {
      for (const [key, entry] of userEntries.entries()) {
        if (entry.occurredAtMs < cutoffMs) {
          userEntries.delete(key)
          evicted += 1
        }
      }

      if (userEntries.size === 0) {
        this.#entriesByUser.delete(ownerUserId)
      }
    }

    return evicted
  }

  clear(): void {
    this.#hydrationGeneration += 1
    this.#entriesByUser.clear()
    this.#evictedDevicesDuringHydration.clear()
    this.#evictedUsersDuringHydration.clear()
    this.#hydrated = false
    this.#hydrationPromise = null
  }

  override dispose(): void {
    if (this.#sweepTimer !== null) {
      clearInterval(this.#sweepTimer)
      this.#sweepTimer = null
    }
  }

  #collectWindowEntries(userIds: readonly number[], nowMs: number): RealtimePulseEntry[] {
    const currentMinuteStartMs = floorToMinuteMs(nowMs)
    const fromMs = currentMinuteStartMs - (REALTIME_WINDOW_MINUTES - 1) * MINUTE_MS
    const cutoffMs = nowMs - RETENTION_MS
    const collected: RealtimePulseEntry[] = []

    for (const userId of userIds) {
      const userEntries = this.#entriesByUser.get(userId)
      if (!userEntries) {
        continue
      }

      for (const [key, entry] of userEntries.entries()) {
        if (entry.occurredAtMs < cutoffMs) {
          userEntries.delete(key)
          continue
        }
        if (entry.minuteBucketMs >= fromMs && entry.minuteBucketMs <= currentMinuteStartMs) {
          collected.push(entry)
        }
      }

      if (userEntries.size === 0) {
        this.#entriesByUser.delete(userId)
      }
    }

    return collected
  }

  #buildSnapshotFromEntries(
    entries: readonly RealtimePulseEntry[],
    nowMs: number,
    scope:
      | { mode: 'personal'; resolveDeviceLabel: (deviceId: string) => string }
      | { mode: 'organization'; resolveMemberLabel: (userIdKey: string) => string }
  ): OverviewRealtimeResponse {
    const currentMinuteStartMs = floorToMinuteMs(nowMs)
    const fromMs = currentMinuteStartMs - (REALTIME_WINDOW_MINUTES - 1) * MINUTE_MS

    const byMinute = new Map<number, MinuteTotalsAccumulator>()
    const byPrimaryEntity = new Map<string, Map<number, EntityMinuteAccumulator>>()
    const byProject =
      scope.mode === 'personal' ? new Map<string, Map<number, EntityMinuteAccumulator>>() : null

    let sumTotalTokens = 0
    let sumCostNanoUsd = 0
    let sumRequestCount = 0

    for (const entry of entries) {
      sumTotalTokens += entry.totalTokens
      sumCostNanoUsd += entry.costNanoUsd
      sumRequestCount += 1

      let minuteAcc = byMinute.get(entry.minuteBucketMs)
      if (!minuteAcc) {
        minuteAcc = { totalTokens: 0, costNanoUsd: 0, requestCount: 0 }
        byMinute.set(entry.minuteBucketMs, minuteAcc)
      }
      minuteAcc.totalTokens += entry.totalTokens
      minuteAcc.costNanoUsd += entry.costNanoUsd
      minuteAcc.requestCount += 1

      const primaryKey = scope.mode === 'personal' ? entry.deviceId : String(entry.ownerUserId)
      accumulateEntityMinute(
        byPrimaryEntity,
        primaryKey,
        entry.minuteBucketMs,
        entry.totalTokens,
        entry.costNanoUsd
      )

      if (byProject) {
        accumulateEntityMinute(
          byProject,
          normalizeProjectRankingKey(entry.projectId ?? ''),
          entry.minuteBucketMs,
          entry.totalTokens,
          entry.costNanoUsd
        )
      }
    }

    const points: OverviewRealtimeMinutePoint[] = []
    for (let index = 0; index < REALTIME_WINDOW_MINUTES; index++) {
      const bucketStartMs = fromMs + index * MINUTE_MS
      const acc = byMinute.get(bucketStartMs)
      points.push({
        bucketStart: new Date(bucketStartMs).toISOString(),
        totalTokens: acc?.totalTokens ?? 0,
        estimatedCostUsd: acc ? nanoUsdToUsd(acc.costNanoUsd) : 0,
        turnCount: 0,
        requestCount: acc?.requestCount ?? 0,
      })
    }

    const rankings =
      scope.mode === 'personal'
        ? {
            devices: buildEntityRankings(byPrimaryEntity, scope.resolveDeviceLabel),
            projects: buildEntityRankings(byProject!, formatProjectRankingLabel),
          }
        : {
            members: buildEntityRankings(byPrimaryEntity, scope.resolveMemberLabel),
          }

    return {
      generatedAt: new Date(nowMs).toISOString(),
      windowMinutes: REALTIME_WINDOW_MINUTES,
      points,
      totals: {
        totalTokens: sumTotalTokens,
        estimatedCostUsd: nanoUsdToUsd(sumCostNanoUsd),
        turnCount: 0,
        requestCount: sumRequestCount,
      },
      rankings,
    }
  }

  #notifyUsersDirty(userIds: ReadonlySet<number>): void {
    for (const listener of this.#dirtyListeners) {
      try {
        listener(userIds)
      } catch {
        // Listener failures must never disrupt realtime telemetry ingestion.
      }
    }
  }
}

function buildEntryKey(deviceId: string, requestId: string): string {
  return `${deviceId}\u0000${requestId}`
}

function inWindow(at: number, now: number) {
  return at >= floorToMinuteMs(now) - (REALTIME_WINDOW_MINUTES - 1) * MINUTE_MS
}

function floorToMinuteMs(epochMs: number): number {
  return Math.floor(epochMs / MINUTE_MS) * MINUTE_MS
}

function resolveOccurredAtMs(
  raw: number | string | Date | undefined,
  nowMs: number
): number | null {
  let parsedMs: number

  if (raw === undefined) {
    parsedMs = nowMs
  } else if (raw instanceof Date) {
    parsedMs = raw.getTime()
  } else if (typeof raw === 'number') {
    if (!Number.isFinite(raw)) {
      return null
    }
    parsedMs = Math.trunc(raw)
  } else {
    const trimmed = raw.trim()
    parsedMs = trimmed.length === 0 ? nowMs : Date.parse(trimmed)
  }

  if (!Number.isFinite(parsedMs)) {
    return null
  }

  if (parsedMs < nowMs - RETENTION_MS) {
    return null
  }

  if (parsedMs > nowMs + FUTURE_CLAMP_TOLERANCE_MS) {
    return nowMs
  }

  return parsedMs
}

function accumulateEntityMinute(
  byEntity: Map<string, Map<number, EntityMinuteAccumulator>>,
  entityKey: string,
  minuteBucketMs: number,
  totalTokens: number,
  costNanoUsd: number
): void {
  if (!entityKey) {
    return
  }

  let buckets = byEntity.get(entityKey)
  if (!buckets) {
    buckets = new Map<number, EntityMinuteAccumulator>()
    byEntity.set(entityKey, buckets)
  }

  let acc = buckets.get(minuteBucketMs)
  if (!acc) {
    acc = { totalTokens: 0, costNanoUsd: 0 }
    buckets.set(minuteBucketMs, acc)
  }

  acc.totalTokens += totalTokens
  acc.costNanoUsd += costNanoUsd
}

function buildEntityRankings(
  byEntity: Map<string, Map<number, EntityMinuteAccumulator>>,
  resolveLabel: (key: string) => string
): OverviewRealtimeRankingItem[] {
  const items: OverviewRealtimeRankingItem[] = []

  for (const [key, buckets] of byEntity.entries()) {
    const ordered = [...buckets.entries()]
      .filter(([, acc]) => acc.totalTokens > 0)
      .sort((a, b) => a[0] - b[0])

    if (ordered.length === 0) {
      continue
    }

    const minuteTokens: number[] = []
    const minuteCosts: number[] = []

    for (const [, acc] of ordered) {
      minuteTokens.push(acc.totalTokens)
      minuteCosts.push(nanoUsdToUsd(acc.costNanoUsd))
    }

    const lastIndex = ordered.length - 1
    const lastBucketMs = ordered[lastIndex]![0]

    items.push({
      key,
      label: resolveLabel(key),
      activeMinutes: ordered.length,
      lastBucketStart: new Date(lastBucketMs).toISOString(),
      latestTokens: minuteTokens[lastIndex]!,
      medianTokens: Math.round(computeMedian(minuteTokens)),
      maxTokens: Math.max(...minuteTokens),
      latestCostUsd: roundUsd4(minuteCosts[lastIndex]!),
      medianCostUsd: roundUsd4(computeMedian(minuteCosts)),
      maxCostUsd: roundUsd4(Math.max(...minuteCosts)),
    })
  }

  return items.sort((a, b) => {
    if (b.latestTokens !== a.latestTokens) return b.latestTokens - a.latestTokens
    if (b.lastBucketStart !== a.lastBucketStart) {
      return b.lastBucketStart.localeCompare(a.lastBucketStart)
    }
    return a.label.localeCompare(b.label)
  })
}

function computeMedian(values: readonly number[]): number {
  if (values.length === 0) return 0
  const sorted = [...values].sort((a, b) => a - b)
  const mid = Math.floor(sorted.length / 2)
  if (sorted.length % 2 === 1) {
    return sorted[mid]!
  }
  return (sorted[mid - 1]! + sorted[mid]!) / 2
}

function roundUsd4(value: number): number {
  if (!Number.isFinite(value) || value <= 0) {
    return 0
  }
  return Math.round(value * 10_000) / 10_000
}

function toNonNegativeInt(value: number): number {
  if (!Number.isFinite(value) || value <= 0) {
    return 0
  }
  return Math.trunc(value)
}

function normalizeOptionalString(value: string | undefined): string | undefined {
  if (typeof value !== 'string') {
    return undefined
  }
  const trimmed = value.trim()
  return trimmed.length > 0 ? trimmed : undefined
}

function formatFallbackDeviceName(deviceId: string): string {
  return deviceId.slice(0, 8)
}
