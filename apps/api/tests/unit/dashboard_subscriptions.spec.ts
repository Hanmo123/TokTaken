import { test } from '@japa/runner'
import type { OverviewRealtimeResponse, TelemetryRealtimeWsServerMessage } from '@toktaken/shared'
import type OrganizationRepository from '#repositories/organization_repository'
import type { TelemetryStoreContract } from '#telemetry/contracts/telemetry_store_contract'
import type { RealtimeTelemetryStoreContract } from '#telemetry/realtime/realtime_store_contract'
import DashboardSubscriptions, {
  type DashboardSession,
} from '#telemetry/realtime/dashboard_subscriptions'

function view(totalTokens: number): OverviewRealtimeResponse {
  const generatedAt = '2026-12-01T12:00:00.000Z'
  const totals = { totalTokens, requestCount: 1, turnCount: 0, estimatedCostUsd: 0 }
  return {
    generatedAt,
    windowMinutes: 1,
    points: [{ bucketStart: generatedAt, ...totals }],
    totals,
    rankings: { devices: [], projects: [] },
  }
}

function subscriber() {
  const messages: TelemetryRealtimeWsServerMessage[] = []
  const session: DashboardSession = {
    userId: 1,
    subscriptions: new Map(),
    send: (msg) => {
      messages.push(msg)
    },
  }
  return { session, messages }
}

test('in-flight subscribe serializes writes, shares a diff, and releases the last baseline', async ({
  assert,
}) => {
  const first = Promise.withResolvers<OverviewRealtimeResponse>()
  let calls = 0
  let current = 7
  const hub = new DashboardSubscriptions(
    { getPersonalRealtime: async () => (++calls === 1 ? first.promise : view(current)) },
    {} as OrganizationRepository,
    {} as RealtimeTelemetryStoreContract,
    {} as TelemetryStoreContract
  )
  const a = subscriber()
  const b = subscriber()
  const target = { scope: 'personal' } as const
  const settle = () => new Promise<void>((resolve) => setImmediate(resolve))
  try {
    hub.subscribe(a.session, target, 1)
    hub.subscribe(b.session, target, 2)
    await hub.dirty(new Set([1]))
    assert.equal(calls, 1)
    assert.deepEqual(a.messages, [])
    first.resolve(view(1))
    await settle()
    assert.equal(calls, 2)
    assert.deepEqual(
      a.messages.map((m) => m.type),
      ['snapshot', 'delta']
    )
    assert.include(b.messages[0]!, { type: 'snapshot', epoch: 2, version: 2 })
    current++
    await hub.dirty(new Set([1]))
    await settle()
    assert.equal(calls, 3)
    const left = a.messages.at(-1)!
    const right = b.messages.at(-1)!
    if (left.type !== 'delta' || right.type !== 'delta') throw new Error('Expected shared delta')
    assert.strictEqual(left.data, right.data)
    hub.unsubscribe(a.session)
    hub.unsubscribe(b.session)
    assert.isFalse(hub.active)
    hub.subscribe(a.session, target, 3)
    await settle()
    assert.include(a.messages.at(-1)!, { type: 'snapshot', epoch: 3, version: 1 })
  } finally {
    hub.close()
  }
})

test('unsubscribe during authorization discards stale reads, including across rapid re-subscribe', async ({
  assert,
}) => {
  const first = Promise.withResolvers<OverviewRealtimeResponse>()
  let calls = 0
  const hub = new DashboardSubscriptions(
    { getPersonalRealtime: async () => (++calls === 1 ? first.promise : view(12)) },
    {} as OrganizationRepository,
    {} as RealtimeTelemetryStoreContract,
    {} as TelemetryStoreContract
  )
  const { session, messages } = subscriber()
  try {
    hub.subscribe(session, { scope: 'personal' }, 1)
    hub.unsubscribe(session, 'personal')
    hub.subscribe(session, { scope: 'personal' }, 2)
    first.resolve(view(42))
    await new Promise<void>((resolve) => setImmediate(resolve))
    assert.lengthOf(messages, 1)
    assert.include(messages[0]!, { type: 'snapshot', epoch: 2, version: 1 })
  } finally {
    hub.close()
  }
})
