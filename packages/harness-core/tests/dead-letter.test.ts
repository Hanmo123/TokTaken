import assert from 'node:assert/strict'
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { test, type TestContext } from 'node:test'
import type { TelemetryTurnIngestInput as Turn } from '@toktaken/shared'
import {
  boundIdentifier,
  DiskSpoolStore,
  inspectDeadLetters,
  loadReporterConfig,
  repairDeadLetters,
  resolveReporterPaths,
  sanitizeTurnPayload,
  TelemetryReporter,
  type SpoolEntry,
} from '../src/index.js'

function turn(turnId: string): Turn {
  return {
    harness: 'pi',
    sessionId: 'session',
    turnId,
    parentTurnId: 'parent',
    endedAt: '2026-04-12T10:00:00.000Z',
    durationSource: 'native',
    durationMs: 15,
    requests: [
      {
        requestId: 'request-' + turnId,
        sequence: 0,
        type: 'main',
        model: 'model',
        durationMs: 12,
        ttftMs: 8,
        usage: { inputTokens: 10, outputTokens: 3 },
      },
    ],
  }
}

const dropped = { status: 'dropped', attempts: 20, lastError: 'HTTP_500' } as const
const sent = { status: 'sent', attempts: 3, lastAttemptAt: '2026-04-12T10:01:00Z' } as const
const pending = { status: 'pending', attempts: 0 } as const
const duplicate = { status: 'duplicate', attempts: 1 } as const

async function fixture(t: TestContext, names = ['primary']) {
  const homeDir = await mkdtemp(path.join(os.tmpdir(), 'tt-repair-'))
  t.after(() => rm(homeDir, { recursive: true, force: true }))
  const paths = resolveReporterPaths({ homeDir, env: {} })
  const spool = new DiskSpoolStore(paths)
  const config = await loadReporterConfig({
    paths,
    env: {
      TOKTAKEN_UPSTREAMS: JSON.stringify(
        names.map((name) => ({
          name,
          apiUrl: 'https://' + name + '.test',
          deviceKey: 'tt_dev_fixture',
        }))
      ),
    },
  })
  const options = { paths, upstreams: config.upstreams }
  const calls: { name: string; payload: Turn }[] = []
  const reporter = new TelemetryReporter({
    config,
    spool,
    logger: { debug() {}, warn() {}, error() {}, info() {} },
    clients: Object.fromEntries(
      names.map((name) => [
        name,
        {
          async ingestTurn(payload: Turn) {
            calls.push({ name, payload })
            return {
              sessionId: payload.sessionId,
              turnId: payload.turnId,
              duplicate: false,
              deviceId: 'dev',
              acceptedRequests: payload.requests.length,
              driver: 'test',
            }
          },
        },
      ])
    ),
  })
  const archive = async (file: string, data: unknown) => {
    await mkdir(paths.deadLetterDir, { recursive: true })
    await writeFile(
      path.join(paths.deadLetterDir, file),
      typeof data === 'string' ? data : JSON.stringify(data)
    )
  }
  const snapshot = async () => {
    const files = await readdir(paths.deadLetterDir)
    return Promise.all(
      files
        .sort()
        .map(async (file) => [file, await readFile(path.join(paths.deadLetterDir, file), 'utf8')])
    )
  }
  return { paths, spool, options, reporter, calls, archive, snapshot }
}

test('legacy archives normalize once, preserve clean IDs, and flush only after explicit delivery', async (t) => {
  const { spool, options, reporter, calls, snapshot } = await fixture(t)
  const clean = turn('clean')
  const dirty = turn('a\0b')
  dirty.sessionId = 's\0ession'
  dirty.parentTurnId = 'p\0arent'
  dirty.projectKey = 'p\0roject'
  dirty.tags = { 't\0ag': 'v\0alue' }
  dirty.durationMs = 2_147_483_648
  const first = dirty.requests[0]!
  first.model = 'm\0odel'
  first.durationMs = 2_147_483_649
  first.ttftMs = 90_000_000_000
  first.tags = { foo: 'b\0ar' }
  dirty.requests.push({ ...first, requestId: 'request-ab\0', sequence: 1 })
  await spool.moveToDeadLetter(await spool.enqueue(dirty), 'rejected legacy payload')
  const exhausted = await spool.enqueue(clean)
  await spool.moveToDeadLetter({ ...exhausted, attempts: 19 }, 'HTTP_500')
  const transient = await spool.enqueue(turn('network'))
  await spool.writeDeadLetterForUpstream(transient, 'primary', 'network timeout', false)
  await spool.remove(transient.id)

  const before = await snapshot()
  const report = await inspectDeadLetters(options)
  assert.equal(report.repairable, 3)
  assert.deepEqual(await snapshot(), before)
  assert.equal(await spool.count(), 0)
  const tags = report.items.flatMap((i) => i.categories)
  for (const category of [
    'legacy-nul',
    'out-of-range-timing',
    'sanitizable-payload',
    'retry-exhausted',
    'transient-failure',
  ])
    assert.ok(tags.includes(category), category)
  assert.equal((await repairDeadLetters(options)).repaired, 3)
  assert.equal(calls.length, 0)
  assert.deepEqual(await snapshot(), [])
  const entries = await spool.list()
  assert.equal(entries.length, 3)
  assert.equal((await repairDeadLetters(options)).repaired, 0)
  assert.deepEqual(await spool.list(), entries)
  assert.deepEqual(entries.find((e) => e.id === exhausted.id)!.payload, clean)
  for (const entry of entries) assert.deepEqual(entry.deliveries, { primary: pending })
  const fixed = entries.find(
    (e) => e.payload.turnId === boundIdentifier(dirty.turnId, 128)
  )!.payload
  assert.equal(fixed.sessionId, boundIdentifier(dirty.sessionId, 128))
  assert.equal(fixed.parentTurnId, boundIdentifier(dirty.parentTurnId!, 128))
  assert.equal(fixed.projectKey, 'project')
  assert.deepEqual(fixed.tags, { tag: 'value' })
  assert.equal(fixed.durationMs, 0)
  assert.equal(fixed.durationSource, 'unknown')
  assert.equal(new Set(fixed.requests.map((r) => r.requestId)).size, 2)
  for (const [i, req] of fixed.requests.entries()) {
    assert.equal(req.requestId, boundIdentifier(dirty.requests[i]!.requestId!, 128))
    assert.equal(req.model, 'model')
    assert.deepEqual(req.tags, { foo: 'bar' })
    assert.equal(req.durationMs, 0)
    assert.equal(req.ttftMs, null)
  }
  assert.equal((await reporter.flush()).sent, 3)
  assert.deepEqual(
    calls.map((c) => c.payload),
    entries.map((e) => e.payload)
  )
  assert.equal(await spool.count(), 0)
})

test('filter restores only the failed target, never stale pending siblings, then flushes in isolation', async (t) => {
  const { paths, spool, options, calls, reporter } = await fixture(t, [
    'primary',
    'secondary',
    'tertiary',
    'late',
    'confirmed',
  ])
  const original = await spool.enqueue(turn('multi'), {
    deliveries: {
      primary: sent,
      secondary: dropped,
      tertiary: dropped,
      late: pending,
      confirmed: duplicate,
    },
  })
  for (const name of ['secondary', 'tertiary']) {
    await spool.writeDeadLetterForUpstream(original, name, 'HTTP_500')
  }
  await spool.remove(original.id)
  const sibling = path.join(paths.deadLetterDir, original.id + '.tertiary.json')
  const before = await readFile(sibling)
  const repair = await repairDeadLetters({ ...options, upstream: 'secondary' })
  assert.equal(repair.repaired, 1)
  assert.equal(repair.skipped, 1)
  assert.deepEqual(await readFile(sibling), before)
  assert.deepEqual((await spool.list())[0]!.deliveries, {
    primary: sent,
    secondary: pending,
    tertiary: dropped,
    confirmed: duplicate,
  })
  assert.equal((await reporter.flush()).sent, 1)
  assert.deepEqual(
    calls.map((c) => c.name),
    ['secondary']
  )
  assert.equal((await repairDeadLetters(options)).repaired, 1)
  assert.equal((await reporter.flush()).sent, 1)
  assert.deepEqual(
    calls.map((c) => c.name),
    ['secondary', 'tertiary']
  )
})

for (const match of ['id', 'raw hash', 'sanitized hash']) {
  test(
    'recovers after spool commit before unlink by ' + match + ' without rolling back active state',
    async (t) => {
      const { spool, options, snapshot } = await fixture(t, ['primary', 'secondary', 'tertiary'])
      const raw = turn('re\0try')
      const active = await spool.enqueue(
        match === 'sanitized hash' ? sanitizeTurnPayload(raw) : raw,
        {
          deliveries: {
            primary: duplicate,
            secondary: pending,
            tertiary: { ...pending, attempts: 4 },
          },
        }
      )
      const record: SpoolEntry = {
        ...active,
        id: match === 'id' ? active.id : 'older-archive',
        payload: raw,
        deliveries: { primary: pending, secondary: dropped, tertiary: dropped },
      }
      await spool.writeDeadLetterForUpstream(record, 'secondary', 'old failure')
      assert.equal((await repairDeadLetters(options)).repaired, 1)
      assert.deepEqual(await snapshot(), [])
      assert.deepEqual(await spool.list(), [{ ...active, payload: sanitizeTurnPayload(raw) }])
      await spool.updateEntry({ ...active, deliveries: { ...active.deliveries, secondary: sent } })
      await spool.writeDeadLetterForUpstream(record, 'secondary', 'stale archive')
      assert.equal((await repairDeadLetters(options)).repaired, 1)
      assert.deepEqual((await spool.list())[0]!.deliveries?.secondary, sent)
      assert.equal(await spool.count(), 1)
    }
  )
}

test('legacy combined failures survive a partial repair and converge into one active turn', async (t) => {
  const { spool, options, snapshot } = await fixture(t, ['primary', 'secondary', 'tertiary'])
  const entry = await spool.enqueue(turn('combined'), {
    deliveries: { primary: sent, secondary: dropped, tertiary: dropped },
  })
  await spool.moveToDeadLetter(entry, 'HTTP_500')
  assert.equal((await repairDeadLetters({ ...options, upstream: 'secondary' })).repaired, 1)
  assert.deepEqual((await inspectDeadLetters(options)).items[0]!.targets, ['tertiary'])
  assert.equal((await repairDeadLetters({ ...options, upstream: 'secondary' })).repaired, 0)
  assert.equal((await repairDeadLetters(options)).repaired, 1)
  assert.deepEqual(await snapshot(), [])
  assert.equal(await spool.count(), 1)
  assert.deepEqual((await spool.list())[0]!.deliveries, {
    primary: sent,
    secondary: pending,
    tertiary: pending,
  })
})

test('write failure retains the exact source and a subsequent repair succeeds', async (t) => {
  const { spool, options, snapshot } = await fixture(t)
  await spool.moveToDeadLetter(await spool.enqueue(turn('disk-full')), 'HTTP_500')
  const before = await snapshot()
  const write = t.mock.method(DiskSpoolStore.prototype, 'updateEntry', async () => {
    throw new Error('injected disk full')
  })
  const report = await repairDeadLetters(options)
  assert.equal(report.failed, 1)
  assert.match(report.items[0]!.explanation, /injected disk full/)
  assert.deepEqual(await snapshot(), before)
  assert.equal(await spool.count(), 0)
  write.mock.restore()
  assert.equal((await repairDeadLetters(options)).repaired, 1)
})

test('corrupt, ambiguous, disabled, conflicting and invalid records are explained and preserved', async (t) => {
  const { spool, options, archive, snapshot } = await fixture(t, ['primary', 'disabled'])
  options.upstreams[1]!.enabled = false
  const active = await spool.enqueue(turn('active'), { deliveries: { primary: sent } })
  const payload = turn('other')
  const base = { id: 'archived', failedUpstream: 'primary', payload }
  const bad: [string, unknown][] = [
    ['corrupt-json', '{"payload":'],
    ['missing-payload', { id: 'bad' }],
    ['invalid-record', { ...base, id: '../outside' }],
    [
      'invalid-usage',
      { ...base, payload: { ...payload, requests: [{ ...payload.requests[0], usage: {} }] } },
    ],
    ['invalid-identity', { ...base, payload: { ...payload, sessionId: '' } }],
    ['empty-requests', { ...base, payload: { ...payload, requests: [] } }],
    ['invalid-deliveries', { ...base, deliveries: { primary: null } }],
    ['unconfigured-upstream', { ...base, failedUpstream: 'removed' }],
    ['disabled-upstream', { ...base, failedUpstream: 'disabled' }],
    ['ambiguous-upstream', { ...base, failedUpstream: undefined }],
    ['already-delivered', { ...base, deliveries: { primary: sent } }],
    ['spool-conflict', { ...base, id: active.id }],
  ]
  for (const [category, data] of bad) await archive(category + '.json', data)
  const before = await snapshot()
  const report = await repairDeadLetters(options)
  assert.equal(report.unrepairable, bad.length)
  assert.equal(report.repaired, 0)
  for (const item of report.items) {
    assert.ok(item.categories.includes(item.file.slice(0, -5)), item.file)
    assert.ok(item.explanation)
  }
  assert.deepEqual(await snapshot(), before)
  assert.deepEqual(await spool.list(), [active])
})

test('same-turn archives merge into a live queue without resetting a pending sibling', async (t) => {
  const { spool, options, reporter, calls } = await fixture(t, ['primary', 'one', 'two', 'other'])
  const other = { ...pending, attempts: 5, lastError: 'timeout' }
  const live = await spool.enqueue(turn('merge'), {
    deliveries: { primary: sent, one: dropped, two: dropped, other },
  })
  for (const name of ['one', 'two']) {
    await spool.writeDeadLetterForUpstream(live, name, 'HTTP_500')
  }
  assert.equal((await repairDeadLetters(options)).repaired, 2)
  assert.equal(await spool.count(), 1)
  assert.deepEqual((await spool.list())[0]!.deliveries, {
    primary: sent,
    one: pending,
    two: pending,
    other,
  })
  assert.equal((await reporter.flush()).sent, 3)
  assert.deepEqual(calls.map((c) => c.name).sort(), ['one', 'other', 'two'])
})
