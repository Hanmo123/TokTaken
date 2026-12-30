import {
  diffRealtime,
  type OverviewRealtimeResponse,
  type TelemetryRealtimeWsServerMessage,
} from '@toktaken/shared'
import type OrganizationRepository from '#repositories/organization_repository'
import type TelemetryAnalyticsService from '#services/telemetry_analytics_service'
import type { TelemetryStoreContract } from '#telemetry/contracts/telemetry_store_contract'
import type { RealtimeTelemetryStoreContract } from '#telemetry/realtime/realtime_store_contract'

export interface DashboardSession {
  userId: number
  send: (message: TelemetryRealtimeWsServerMessage) => void
  subscriptions: Map<string, Subscription>
}

type Target = { scope: 'personal' } | { scope: 'organization'; organizationId: number }

interface Subscription {
  session: DashboardSession
  epoch: number | undefined
  initialized: boolean
  feed: Feed
}

interface Feed {
  key: string
  target: Target
  id: number
  subscribers: Set<Subscription>
  baseline?: OverviewRealtimeResponse
  version: number
  refreshing: boolean
  pending: boolean
}

const MINUTE_MS = 60_000

/** One ordered stream per personal owner or organization, shared by all open sockets. */
export default class DashboardSubscriptions {
  readonly #feeds = new Map<string, Feed>()
  #minuteTimer?: ReturnType<typeof setTimeout>

  constructor(
    private readonly analytics: Pick<TelemetryAnalyticsService, 'getPersonalRealtime'>,
    private readonly organizations: OrganizationRepository,
    private readonly store: RealtimeTelemetryStoreContract,
    private readonly telemetry: TelemetryStoreContract
  ) {}

  get active(): boolean {
    return this.#feeds.size > 0
  }

  subscribe(session: DashboardSession, target: Target, epoch?: number): void {
    const id = target.scope === 'personal' ? session.userId : target.organizationId
    const key = target.scope + ':' + id
    let feed = this.#feeds.get(key)
    if (!feed) {
      feed = {
        key,
        id,
        target,
        subscribers: new Set(),
        version: 0,
        refreshing: false,
        pending: false,
      }
      this.#feeds.set(key, feed)
      this.#scheduleMinute()
    }
    const previous = session.subscriptions.get(key)
    if (previous) feed.subscribers.delete(previous)
    // V2 personal feeds always use deltas, including URL-based subscriptions.
    // Otherwise every pulse would retransmit the entire private directory mapping.
    const sub = {
      session,
      epoch: epoch ?? (target.scope === 'personal' ? 1 : undefined),
      feed,
      initialized: false,
    }
    session.subscriptions.set(key, sub)
    feed.subscribers.add(sub)
    void this.#refresh(feed)
  }

  unsubscribe(session: DashboardSession, scope?: Target['scope'], organizationId?: number): void {
    for (const sub of session.subscriptions.values()) {
      const { feed } = sub
      if (scope && feed.target.scope !== scope) continue
      if (organizationId && feed.id !== organizationId) continue
      this.#release(sub)
    }
  }

  #release(sub: Subscription): void {
    const { feed, session } = sub
    session.subscriptions.delete(feed.key)
    feed.subscribers.delete(sub)
    if (!feed.subscribers.size) {
      this.#feeds.delete(feed.key)
      delete feed.baseline
      if (!this.#feeds.size) {
        clearTimeout(this.#minuteTimer)
        this.#minuteTimer = undefined
      }
    }
  }

  close(): void {
    for (const feed of this.#feeds.values()) {
      for (const sub of feed.subscribers) this.#release(sub)
    }
  }

  #scheduleMinute(): void {
    if (this.#minuteTimer) return
    this.#minuteTimer = setTimeout(
      () => {
        this.#minuteTimer = undefined
        for (const feed of this.#feeds.values()) void this.#refresh(feed)
        if (this.#feeds.size) this.#scheduleMinute()
      },
      MINUTE_MS - (Date.now() % MINUTE_MS)
    )
    this.#minuteTimer.unref()
  }

  projectChanged(owner: number) {
    const feed = this.#feeds.get('personal:' + owner)
    if (feed) void this.#refresh(feed)
  }

  deviceRenamed(deviceId: string): void {
    for (const feed of this.#feeds.values()) {
      if (feed.baseline?.rankings.devices?.some((row) => row.key === deviceId)) {
        void this.#refresh(feed)
      }
    }
  }

  memberRemoved(organizationId: number, userId: number): void {
    const feed = this.#feeds.get('organization:' + organizationId)
    if (!feed) return
    for (const sub of feed.subscribers) {
      if (sub.session.userId === userId) {
        this.#reject(sub, 'E_ORGANIZATION_NOT_FOUND', 'Organization was not found.')
      }
    }
    if (feed.subscribers.size) void this.#refresh(feed)
  }

  async dirty(users: ReadonlySet<number>): Promise<void> {
    const organizations: number[] = []
    for (const feed of this.#feeds.values()) {
      if (feed.target.scope === 'organization') organizations.push(feed.id)
      else if (users.has(feed.id)) void this.#refresh(feed)
    }
    if (!organizations.length) return
    const affected = await this.organizations.findOrganizationIdsContainingUsers(organizations, [
      ...users,
    ])
    for (const id of affected) {
      const feed = this.#feeds.get('organization:' + id)
      if (feed) void this.#refresh(feed)
    }
  }

  async #refresh(feed: Feed): Promise<void> {
    // Never publish an async read to a subscriber added after its authorization began.
    // One trailing read covers any number of overlapping subscriptions and dirty flushes.
    if (feed.refreshing) {
      feed.pending = true
      return
    }
    feed.refreshing = true
    do {
      feed.pending = false
      const subscribers = [...feed.subscribers]
      try {
        let data: OverviewRealtimeResponse
        if (feed.target.scope === 'personal') {
          data = await this.analytics.getPersonalRealtime(feed.id)
        } else {
          await this.store.ensureHydrated(this.telemetry)
          const members = await this.organizations.listMembers(feed.id)
          const allowed = new Set(members.map((member) => member.userId))
          for (const sub of subscribers) {
            if (!feed.subscribers.has(sub) || allowed.has(sub.session.userId)) continue
            this.#reject(sub, 'E_ORGANIZATION_NOT_FOUND', 'Organization was not found.')
          }
          if (!feed.subscribers.size) break
          data = this.store.buildOrganizationSnapshot(members)
        }
        if (!feed.subscribers.size) break
        const delta = feed.baseline ? diffRealtime(feed.baseline, data) : null
        const baseVersion = feed.version
        if (!feed.baseline || delta) feed.version++
        feed.baseline = data
        for (const sub of subscribers) {
          if (!feed.subscribers.has(sub)) continue
          const { session, epoch } = sub
          if (!sub.initialized || (epoch === undefined && delta)) {
            session.send({
              type: 'snapshot',
              ...feed.target,
              data,
              ...(epoch !== undefined && { epoch, version: feed.version }),
            })
            sub.initialized = true
          } else if (epoch !== undefined && delta) {
            session.send({
              type: 'delta',
              ...feed.target,
              epoch,
              baseVersion,
              version: feed.version,
              data: delta,
            })
          }
        }
      } catch {
        for (const sub of subscribers) {
          if (feed.subscribers.has(sub) && !sub.initialized) {
            this.#reject(sub, 'E_REALTIME_SNAPSHOT_FAILED', 'Failed to load realtime snapshot.')
          }
        }
      }
    } while (feed.pending && feed.subscribers.size)
    feed.refreshing = false
  }

  #reject(sub: Subscription, code: string, message: string): void {
    this.#release(sub)
    sub.session.send({
      type: 'error',
      ...sub.feed.target,
      code,
      message,
      ...(sub.epoch !== undefined && { epoch: sub.epoch }),
    })
  }
}
