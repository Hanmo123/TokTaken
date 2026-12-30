import assert from 'node:assert/strict'
import { once } from 'node:events'
import { createHash } from 'node:crypto'
import { mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { test, type TestContext } from 'node:test'
import type { TelemetryTurnIngestInput as Turn } from '@toktaken/shared'
import { WebSocketServer } from 'ws'
import {
  DiskSpoolStore,
  FileCursorStore,
  FlushRun,
  IngestHttpError,
  inspectDeadLetters,
  loadReporterConfig,
  repairDeadLetters,
  resolveReporterPaths,
  retryAfterMs,
  sanitizeTurnPayload,
  TelemetryReporter,
  TokTakenIngestClient,
  UpstreamWsIngestClient,
} from '../src/index.js'

const logger = { debug() {}, warn() {}, error() {}, info() {} }
const turns = (n: number): Turn[] =>
  Array.from({ length: n }, (_, i) => ({
    turnId: 'turn-' + i,
    sessionId: 's',
    harness: 'pi',
    endedAt: '2026-01-02T00:00:00Z',
    durationMs: 50,
    durationSource: 'derived',
    requests: [
      {
        requestId: 'r-' + i,
        type: 'main',
        model: 'model',
        durationMs: 42,
        usage: { inputTokens: 10, outputTokens: 1 },
      },
    ],
  }))

function ack(batch: readonly Turn[], duplicate = false) {
  const results = batch.map(({ sessionId, turnId }) => ({
    sessionId,
    turnId,
    duplicate,
    deviceId: 'dev',
    acceptedRequests: 1,
    driver: 'test',
  }))
  return {
    results,
    totalTurns: batch.length,
    acceptedTurns: duplicate ? 0 : batch.length,
    duplicateTurns: duplicate ? batch.length : 0,
    acceptedRequests: batch.length,
    driver: 'test',
  }
}

function transport(reply: (batch: Turn[], url: string) => Response | undefined): typeof fetch {
  return async (input, init) => {
    const payload = JSON.parse(String(init?.body))
    const batch = payload.turns ?? [payload]
    const success = ack(batch)
    return (
      reply(batch, String(input)) ??
      Response.json({ data: payload.turns ? success : success.results[0] })
    )
  }
}

async function setup(t: TestContext, multi = false) {
  const homeDir = await mkdtemp(path.join(os.tmpdir(), 'ingest-reliability-'))
  t.after(() => rm(homeDir, { recursive: true, force: true }))
  const paths = resolveReporterPaths({ homeDir, env: {} })
  const spool = new DiskSpoolStore(paths)
  const config = await loadReporterConfig({
    paths,
    env: { TOKTAKEN_API_URL: 'https://primary.test', TOKTAKEN_DEVICE_KEY: 'tt_dev_abcdefgh' },
  })
  if (multi)
    config.upstreams.push({
      ...config.upstreams[0]!,
      name: 'secondary',
      apiUrl: 'https://secondary.test',
      primary: false,
    })
  const reporter = (fetchImpl: typeof fetch) =>
    new TelemetryReporter({ config, spool, logger, fetchImpl })
  const dead = () => readdir(paths.deadLetterDir).catch(() => [])
  return { config, paths, spool, reporter, dead }
}

for (const status of [400, 422, 500]) {
  for (const position of [0, 49, 99]) {
    test('bisects one ' + status + ' at spool index ' + position + ' in 100 turns', async (t) => {
      const f = await setup(t)
      let poison = ''
      let calls = 0
      const delivered: string[] = []
      const reporter = f.reporter(
        transport((batch) => {
          calls++
          if (batch.some((turn) => turn.turnId === poison)) return new Response(null, { status })
          delivered.push(...batch.map((turn) => turn.turnId))
        })
      )
      await reporter.enqueueTurns(turns(100))
      poison = (await f.spool.list())[position]!.payload.turnId
      const run = new FlushRun()
      const summary = await reporter.flush({ run })
      assert.equal(summary.sent, 99)
      assert.equal(delivered.length, 99)
      assert.equal(new Set(delivered).size, 99)
      assert.ok(!delivered.includes(poison))
      assert.ok(calls <= 16, String(calls))
      assert.equal(summary.dropped, status === 500 ? 0 : 1)
      assert.equal(summary.deferred, status === 500 ? 1 : 0)
      assert.equal((await f.dead()).length, summary.dropped)
      assert.equal(await f.spool.count(), summary.deferred)
      if (status === 500) {
        const [item] = await f.spool.list()
        assert.equal(item?.payload.turnId, poison)
        assert.equal(item?.deliveries?.default?.attempts, 1)
        const before = calls
        await reporter.flush({ run })
        assert.equal(calls, before)
        poison = ''
        assert.equal((await reporter.flush()).sent, 1)
      }
    })
  }
}

test('a global 500 allows one bootstrap probe and no payload retries, including at the retry limit', async (t) => {
  const f = await setup(t)
  let down = true
  let calls = 0
  const reporter = f.reporter(
    transport(() => {
      calls++
      if (down) return new Response(null, { status: 500 })
    })
  )
  await f.spool.enqueueBatch(turns(100), {
    deliveries: { default: { attempts: 19, status: 'pending' } },
  })
  const before = await f.spool.list()
  const result = await reporter.flush()
  assert.equal(calls, 2)
  assert.equal(result.deferred, 100)
  assert.deepEqual(await f.spool.list(), before)
  assert.equal((await f.dead()).length, 0)
  down = false
  assert.equal((await reporter.flush()).sent, 100)
  assert.equal(await f.spool.count(), 0)
})

test('large spool drains in bounded pages with one failure budget and independent upstreams', async (t) => {
  const f = await setup(t, true)
  let down = true
  let primaryCalls = 0
  let observed = 0
  const entries = f.spool.entries.bind(f.spool)
  f.spool.entries = async function* () {
    for await (const entry of entries()) {
      observed++
      yield entry
    }
  }
  const delivered = new Set<string>()
  const reporter = f.reporter(
    transport((batch, url) => {
      if (url.startsWith('https://primary.test')) {
        primaryCalls++
        if (down) return new Response(null, { status: 500 })
      } else {
        for (const turn of batch) delivered.add(turn.turnId)
      }
    })
  )
  await reporter.enqueueTurns(turns(405))
  const progress: number[] = []
  const failed = await reporter.flush({
    onProgress({ completed }) {
      if (!progress.length) assert.equal(observed, 200)
      progress.push(completed)
    },
  })
  assert.equal(primaryCalls, 2)
  assert.equal(progress.at(-1), 405)
  assert.equal(delivered.size, 405)
  assert.equal(failed.sent, 405)
  assert.equal(failed.deferred, 405)
  const pending = await f.spool.list()
  assert.equal(pending.length, 405)
  for (const item of pending) {
    assert.equal(item.deliveries?.default?.attempts, 0)
    assert.equal(item.deliveries?.secondary?.status, 'sent')
  }
  down = false
  const limited = await reporter.flush({ maxItems: 205 })
  assert.equal(limited.sent, 205)
  assert.equal(limited.remaining, 200)
  assert.equal((await reporter.flush()).sent, 200)
  assert.equal(await f.spool.count(), 0)
})

test('a site outage after a healthy batch and widespread 422s both have hard probe limits', async (t) => {
  for (const status of [500, 422]) {
    const f = await setup(t)
    let calls = 0
    const reporter = f.reporter(
      transport(() => {
        if (++calls > 1) return new Response(null, { status })
      })
    )
    await reporter.enqueueTurns(turns(150))
    const result = await reporter.flush()
    assert.equal(result.sent, 50)
    assert.equal(result.remaining, 100)
    assert.equal(result.dropped, 0)
    assert.ok(calls <= (status === 500 ? 6 : 22))
    assert.ok((await f.spool.list()).every((item) => item.attempts === 0))
  }
})

test('parses delay seconds and HTTP dates with a bounded maximum', () => {
  const now = Date.parse('2026-01-01T00:00:00Z')
  assert.equal(retryAfterMs('120', now), 120_000)
  assert.equal(retryAfterMs(new Date(now + 120_000).toUTCString(), now), 120_000)
  assert.equal(retryAfterMs('99999999999', now), 3_600_000)
  assert.equal(retryAfterMs(null, now), 1000)
})

for (const fault of ['401', '403', '429', '429-date', 'network', '408', '503']) {
  test(
    'pauses ' + fault + ' without spending attempts or interrupting a healthy sibling',
    async (t) => {
      const f = await setup(t, true)
      let failedCalls = 0
      let healthy = 0
      const fetch = transport((batch, url) => {
        if (url.startsWith('https://secondary.test')) {
          healthy += batch.length
          return
        }
        failedCalls++
        if (fault === 'network') throw new Error('connection reset')
        const retry = fault === '429-date' ? new Date(Date.now() + 60_000).toUTCString() : '60'
        return new Response(null, {
          status: parseInt(fault, 10),
          headers: { 'retry-after': retry },
        })
      })
      const reporter = f.reporter(fetch)
      await f.spool.enqueueBatch(turns(65), {
        deliveries: {
          default: { attempts: 19, status: 'pending' },
          secondary: { attempts: 0, status: 'pending' },
        },
      })
      const result = await reporter.flush()
      assert.equal(result.sent, 65)
      assert.equal(result.deferred, 65)
      assert.equal(result.dropped, 0)
      assert.equal(failedCalls, 1)
      assert.equal(healthy, 65)
      const entries = await f.spool.list()
      assert.equal(entries.length, 65)
      for (const item of entries) {
        assert.equal(item.deliveries?.default?.attempts, 19)
        assert.equal(item.deliveries?.secondary?.status, 'sent')
      }
      if (fault.startsWith('429')) {
        const retry = await f.reporter(fetch).flush()
        assert.equal(retry.deferred, 65)
        assert.equal(failedCalls, 1)
      } else {
        assert.equal((await f.reporter(transport(() => undefined)).flush()).sent, 65)
      }
      assert.equal((await f.dead()).length, 0)
    }
  )
}

test('re-sanitizes old files without changing IDs, clean keys or upstream confirmations', async (t) => {
  const f = await setup(t, true)
  const dirty = 'a\0b'
  const clean = 'ab'
  const broken = Number.MAX_SAFE_INTEGER
  const turn: Turn = {
    ...turns(1)[0]!,
    durationMs: broken,
    sessionId: dirty,
    turnId: dirty,
    parentTurnId: dirty,
    harness: dirty,
    harnessVersion: dirty,
    projectKey: dirty,
    tags: { [dirty]: dirty },
    requests: [dirty, clean].map((requestId) => ({
      ...turns(1)[0]!.requests[0]!,
      requestId,
      durationMs: broken,
      ttftMs: broken,
      model: dirty,
      provider: dirty,
      subagentRole: dirty,
      reasoningEffort: dirty,
      errorCode: dirty,
      tags: { [dirty]: dirty },
    })),
  }
  const first = sanitizeTurnPayload(turn)
  assert.deepEqual(sanitizeTurnPayload(first), first)
  for (const id of [
    first.sessionId,
    first.turnId,
    first.parentTurnId,
    first.requests[0]?.requestId,
  ]) {
    assert.ok(id && id !== clean && id.length <= 128 && !id.includes('\0'))
  }
  assert.equal(first.requests[1]?.requestId, clean)
  const plain = sanitizeTurnPayload({
    ...turn,
    sessionId: clean,
    parentTurnId: clean,
    turnId: clean,
  })
  assert.deepEqual([plain.sessionId, plain.turnId, plain.parentTurnId], [clean, clean, clean])
  const long = sanitizeTurnPayload({ ...turn, sessionId: 'a'.repeat(200) + dirty })
  assert.ok(long.sessionId.length <= 128 && !long.sessionId.includes('\0'))
  assert.notEqual(
    long.sessionId,
    sanitizeTurnPayload({ ...turn, sessionId: 'a'.repeat(200) + 'ab\0' }).sessionId
  )
  assert.doesNotMatch(JSON.stringify(first), /\\u0000/)
  assert.deepEqual(first.tags, { ab: 'ab' })
  assert.deepEqual(first.requests[0]?.tags, { ab: 'ab' })
  assert.equal(first.durationMs, 0)
  assert.equal(first.durationSource, 'unknown')
  assert.equal(first.requests[0]?.durationMs, 0)
  assert.equal(first.requests[0]?.ttftMs, null)
  const deliveries = {
    default: { status: 'sent' as const, attempts: 2 },
    secondary: { status: 'pending' as const, attempts: 3 },
  }
  const original = await f.spool.enqueue(turn, { deliveries })
  const sent: Array<[string, Turn]> = []
  const reporter = f.reporter(
    transport(([wire], url) => {
      sent.push([url, wire!])
      if (sent.length === 1) return new Response(null, { status: 503 })
    })
  )
  await reporter.enqueueTurns([turn])
  assert.equal(await f.spool.count(), 1)
  assert.equal((await reporter.flush()).deferred, 1)
  const [pending] = await f.spool.list()
  assert.equal(pending?.id, original.id)
  assert.deepEqual(pending?.deliveries, deliveries)
  assert.equal((await reporter.flush()).sent, 1)
  assert.deepEqual(sent, Array(2).fill(['https://secondary.test/api/v1/ingest/turns', first]))
  assert.equal(await f.spool.count(), 0)
})

const invalidAcks = [
  { results: [] },
  { results: ack(turns(7)).results },
  { results: ack(turns(8)).results.reverse() },
  { totalTurns: 9 },
  { duplicateTurns: 1, acceptedTurns: 7 },
  { acceptedTurns: 7 },
  ...[{ sessionId: 'wrong' }, { turnId: 'wrong' }, { duplicate: 'false' }].map((change) => ({
    change,
  })),
]

for (const mode of ['http', 'ws']) {
  test(
    mode + ' rejects the entire malformed ACK, retains 8 records, then confirms duplicates',
    async (t) => {
      const f = await setup(t)
      let fault: (typeof invalidAcks)[number] | undefined
      function reply(batch: Turn[]) {
        const result = ack(batch, !fault)
        if (!fault) return result
        if ('change' in fault) {
          Object.assign(result.results.at(-1)!, fault.change)
          return result
        }
        if ('results' in fault && fault.results?.length === 8) result.results.reverse()
        else Object.assign(result, fault)
        return result
      }
      const http = new TokTakenIngestClient({
        apiUrl: f.config.apiUrl,
        deviceKey: f.config.deviceKey,
        fetchImpl: transport((batch) => {
          const result = reply(batch)
          return Response.json({ data: batch.length === 1 ? result.results[0] : result })
        }),
      })
      let client: TokTakenIngestClient | UpstreamWsIngestClient = http
      if (mode === 'ws') {
        const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
        await once(server, 'listening')
        server.on('connection', (socket) =>
          socket.on('message', (data) => {
            const { seq, turns } = JSON.parse(data.toString())
            socket.send(JSON.stringify({ type: 'turns_ack', seq, data: reply(turns) }))
          })
        )
        const ws = new UpstreamWsIngestClient({
          apiUrl: 'http://127.0.0.1:' + (server.address() as AddressInfo).port,
          deviceKey: f.config.deviceKey,
          fetchImpl: async () => {
            throw new Error('unexpected HTTP fallback')
          },
        })
        t.after(async () => {
          await ws.close()
          server.close()
        })
        client = ws
      }
      const reporter = new TelemetryReporter({ config: f.config, spool: f.spool, logger, client })
      const input = turns(8)
      await reporter.enqueueTurns(input)
      const before = await f.spool.list()
      const isInvalid = (e: unknown) =>
        e instanceof IngestHttpError && e.code === 'E_INVALID_ACK' && e.retryable
      for (fault of invalidAcks) {
        await assert.rejects(client.ingestTurnsBatch(input), isInvalid)
        const result = await reporter.flush()
        assert.deepEqual(
          [result.sent, result.duplicates, result.dropped, result.deferred],
          [0, 0, 0, 8]
        )
        assert.deepEqual(await f.spool.list(), before)
      }
      for (fault of [{ results: [] }, ...invalidAcks.filter((entry) => 'change' in entry)]) {
        await assert.rejects(client.ingestTurn(input[0]!), isInvalid)
        assert.equal((await reporter.reportTurnSync(input[0]!)).status, 'spooled')
        assert.deepEqual(await f.spool.list(), before)
      }
      fault = undefined
      assert.equal((await reporter.flush()).duplicates, 8)
      assert.equal(await f.spool.count(), 0)
    }
  )
}

test('a custom transport cannot confirm a malformed ACK or lose the write-first record', async (t) => {
  const f = await setup(t)
  let staged = 0
  const reporter = new TelemetryReporter({
    config: f.config,
    spool: f.spool,
    logger,
    client: {
      ingestTurn: async () => {
        staged = await f.spool.count()
        return ack(turns(2)).results[1]!
      },
      ingestTurnsBatch: async (batch) => ({ ...ack(batch), results: [] }),
    },
  })
  assert.equal((await reporter.reportTurnSync(turns(1)[0]!)).status, 'spooled')
  assert.equal(staged, 1)
  await reporter.enqueueTurns(turns(8))
  assert.equal((await reporter.flush()).deferred, 8)
  assert.equal(await f.spool.count(), 8)
})

test('a poisoned bootstrap sample rotates on the next run without spending a payload attempt', async (t) => {
  const f = await setup(t)
  const batches: string[][] = []
  const fetch = transport((batch) => {
    batches.push(batch.map((item) => item.turnId))
    if (batch.some((item) => item.turnId === 'turn-7')) return new Response(null, { status: 500 })
  })
  await f.reporter(fetch).enqueueTurns(turns(8))
  assert.equal((await f.reporter(fetch).flush()).deferred, 8)
  assert.equal(batches.length, 2)
  assert.deepEqual(batches[1], ['turn-7'])
  assert.ok((await f.spool.list()).every((entry) => entry.deliveries?.default?.attempts === 0))
  const recovered = await f.reporter(fetch).flush()
  assert.equal(recovered.sent, 7)
  assert.equal(recovered.deferred, 1)
  assert.equal((await f.spool.list())[0]?.deliveries?.default?.attempts, 1)
})

test('only an individually isolated 500 can spend the last payload attempt', async (t) => {
  const f = await setup(t)
  const reporter = f.reporter(
    transport((batch) => {
      if (batch.some((item) => item.turnId === 'turn-0')) return new Response(null, { status: 500 })
    })
  )
  await f.spool.enqueueBatch(turns(8), {
    deliveries: { default: { status: 'pending', attempts: 19 } },
  })
  const result = await reporter.flush()
  assert.equal(result.sent, 7)
  assert.equal(result.dropped, 1)
  assert.equal(result.remaining, 0)
  assert.equal((await f.dead()).length, 1)
})

test('a rate-limited WS upgrade honors Retry-After without an immediate HTTP replay', async (t) => {
  const server = createServer((_req, res) => {
    res.writeHead(429, { 'retry-after': '120' })
    res.end()
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  let fallbacks = 0
  const client = new UpstreamWsIngestClient({
    apiUrl: 'http://127.0.0.1:' + (server.address() as AddressInfo).port,
    deviceKey: 'test',
    fetchImpl: async () => {
      fallbacks++
      return new Response(null, { status: 429 })
    },
  })
  t.after(async () => {
    await client.close()
    server.close()
  })
  const limited = (e: unknown) =>
    e instanceof IngestHttpError && e.status === 429 && e.retryAfterMs === 120_000
  await assert.rejects(client.ingestTurnsBatch(turns(2)), limited)
  await assert.rejects(client.ingestTurn(turns(1)[0]!), limited)
  assert.equal(fallbacks, 0)
})

test('the upstream isolation budget is shared by all staging chunks of a run', async (t) => {
  const f = await setup(t)
  let calls = 0
  const reporter = f.reporter(
    transport((batch) => {
      calls++
      if (batch.length > 1) return new Response(null, { status: 422 })
    })
  )
  const run = new FlushRun()
  for (let i = 0; i < 34; i++) {
    await reporter.enqueueTurns(turns(2).map((item) => ({ ...item, sessionId: 'chunk-' + i })))
    await reporter.flush({ run })
  }
  // 32 rejected batches with two successful child requests each, then one
  // rejection at the budget boundary. Further chunks stay on disk.
  assert.equal(calls, 32 * 3 + 1)
  assert.equal(await f.spool.count(), 4)
  assert.equal((await f.dead()).length, 0)
  assert.equal((await reporter.flush()).sent, 4)
})

test('trims non-NUL whitespace IDs to match API validation while keeping NUL IDs distinct', () => {
  const padded = sanitizeTurnPayload({
    ...turns(1)[0]!,
    sessionId: '  sess-1  ',
    turnId: '  turn-1  ',
    parentTurnId: '  parent-1  ',
    requests: [{ ...turns(1)[0]!.requests[0]!, requestId: '  req-1  ' }],
  })
  assert.equal(padded.sessionId, 'sess-1')
  assert.equal(padded.turnId, 'turn-1')
  assert.equal(padded.parentTurnId, 'parent-1')
  assert.equal(padded.requests[0]?.requestId, 'req-1')

  const blank = sanitizeTurnPayload({
    ...turns(1)[0]!,
    sessionId: '   ',
    turnId: '   ',
    parentTurnId: '   ',
    requests: [{ ...turns(1)[0]!.requests[0]!, requestId: '   ' }],
  })
  assert.equal(blank.sessionId, 'unknown-session')
  assert.equal(blank.turnId, 'unknown-session:turn')
  assert.equal(blank.parentTurnId, undefined)
  assert.equal(blank.requests[0]?.requestId, 'unknown-session:turn:0')

  const nulOnly = sanitizeTurnPayload({
    ...turns(1)[0]!,
    sessionId: ' \0 ',
    turnId: '\0',
  })
  assert.ok(nulOnly.sessionId.startsWith(':h:') && !nulOnly.sessionId.includes('\0'))
  assert.ok(nulOnly.turnId.startsWith(':h:') && nulOnly.turnId !== nulOnly.sessionId)
})

test('spool capacity backpressure rejects excess turns without deleting unconfirmed files', async (t) => {
  const homeDir = await mkdtemp(path.join(os.tmpdir(), 'spool-cap-'))
  t.after(() => rm(homeDir, { recursive: true, force: true }))
  const paths = resolveReporterPaths({ homeDir, env: {} })
  const spool = new DiskSpoolStore({
    spoolDir: paths.spoolDir,
    deadLetterDir: paths.deadLetterDir,
    maxEntries: 2,
  })
  const config = await loadReporterConfig({
    paths,
    env: { TOKTAKEN_API_URL: 'https://primary.test', TOKTAKEN_DEVICE_KEY: 'tt_dev_abcdefgh' },
  })
  const reporter = new TelemetryReporter({ config, spool, logger, fetchImpl: transport(() => undefined) })

  const rejectedIds: string[] = []
  const batch = turns(3)
  const stored = await spool.enqueueBatch(batch, {
    targetUpstreams: ['default'],
    onRejected: (payload, reason) => {
      assert.equal(reason, 'spool_full')
      rejectedIds.push(payload.turnId)
    },
  })
  assert.equal(stored.length, 2)
  assert.deepEqual(rejectedIds, ['turn-2'])

  // Original unconfirmed turns 0 and 1 remain intact on disk; turn 2 was never silently evicted over them.
  const onDisk = await spool.list()
  assert.deepEqual(
    onDisk.map((e) => e.payload.turnId).sort(),
    ['turn-0', 'turn-1']
  )

  // Updating an existing pending turn while at capacity still succeeds via deduplication.
  const dedup = await reporter.enqueueTurnsDetailed([batch[0]!, batch[2]!])
  assert.equal(dedup.queued, 1)
  assert.equal(dedup.rejected, 1)
  assert.equal(dedup.persistedTurnKeys.size, 1)

  // Once resolved entries are drained, new turns can be enqueued cleanly.
  assert.equal((await reporter.flush()).sent, 2)
  const afterDrain = await reporter.enqueueTurnsDetailed([batch[2]!])
  assert.equal(afterDrain.queued, 1)
  assert.equal(afterDrain.rejected, 0)
  assert.equal((await reporter.flush()).sent, 1)
})

test('spool deduplication distinguishes colon-boundary sessionId/turnId pairs and still reads legacy hashes', async (t) => {
  const f = await setup(t)
  const turnA: Turn = { ...turns(1)[0]!, sessionId: 'x:y', turnId: 'z' }
  const turnB: Turn = { ...turns(1)[0]!, sessionId: 'x', turnId: 'y:z' }

  const stored = await f.spool.enqueueBatch([turnA, turnB], { targetUpstreams: ['default'] })
  assert.equal(stored.length, 2)
  assert.notEqual(stored[0]!.id, stored[1]!.id)

  const entries = await f.spool.list()
  assert.equal(entries.length, 2)
  assert.deepEqual(
    entries.map((e) => `${e.payload.sessionId}|${e.payload.turnId}`).sort(),
    ['x:y|z', 'x|y:z']
  )

  // Re-enqueuing turnA deduplicates into turnA's file without colliding with turnB
  const dedupA = await f.spool.enqueueBatch([turnA], { targetUpstreams: ['default'] })
  assert.equal(dedupA.length, 1)
  assert.equal(dedupA[0]!.id, stored[0]!.id)
  assert.equal((await f.spool.list()).length, 2)

  // Legacy pre-upgrade colon-delimited filename is still recognized by enqueueBatch and dead-letter repair
  const legacyTurn: Turn = { ...turns(1)[0]!, sessionId: 'legacy-s', turnId: 'legacy-t' }
  const legacyHash = createHash('sha256')
    .update(`pi:${legacyTurn.sessionId}:${legacyTurn.turnId}`)
    .digest('hex')
    .slice(0, 16)
  const legacyFile = path.join(f.paths.spoolDir, `0000000000001-${legacyHash}.json`)
  await writeFile(
    legacyFile,
    JSON.stringify({
      id: `0000000000001-${legacyHash}`,
      createdAt: '2026-01-02T00:00:00.000Z',
      attempts: 0,
      payload: legacyTurn,
      deliveries: { default: { status: 'pending', attempts: 0 } },
    }),
    'utf8'
  )

  const merged = await f.spool.enqueueBatch([legacyTurn], { targetUpstreams: ['default'] })
  assert.equal(merged.length, 1)
  assert.equal(merged[0]!.id, `0000000000001-${legacyHash}`)

  // Dead-letter record matching the legacy active spool file merges cleanly without duplicating it
  await mkdir(f.paths.deadLetterDir, { recursive: true })
  await writeFile(
    path.join(f.paths.deadLetterDir, 'dead-legacy.json'),
    JSON.stringify({
      id: 'dead-legacy',
      createdAt: '2026-01-02T00:00:00.000Z',
      attempts: 1,
      lastError: 'HTTP 422',
      payload: legacyTurn,
      deliveries: { default: { status: 'dropped', attempts: 1, lastError: 'HTTP 422' } },
    }),
    'utf8'
  )
  const diag = await inspectDeadLetters({ paths: f.paths, upstreams: f.config.upstreams })
  assert.equal(diag.totalFiles, 1)
  const repair = await repairDeadLetters({ paths: f.paths, upstreams: f.config.upstreams })
  assert.equal(repair.repaired, 1)
  assert.equal((await f.spool.list()).length, 3)
})

test('concurrent FileCursorStore writes preserve all sessions without clobbering or regressing', async (t) => {
  const homeDir = await mkdtemp(path.join(os.tmpdir(), 'cursor-lock-'))
  t.after(() => rm(homeDir, { recursive: true, force: true }))
  const paths = resolveReporterPaths({ homeDir, env: {} })

  const writers = Array.from({ length: 16 }, (_, idx) => {
    const store = new FileCursorStore(paths.cursorDir)
    return store.setSessions('codex', [
      {
        sessionId: `sess-${idx}`,
        lastStepIndex: idx + 1,
        lastTurnId: `turn-${idx}`,
        updatedAt: '2026-01-02T00:00:00.000Z',
      },
    ])
  })
  await Promise.all(writers)

  const reader = new FileCursorStore(paths.cursorDir)
  const snap = await reader.snapshot('codex')
  assert.equal(Object.keys(snap).length, 16)
  for (let idx = 0; idx < 16; idx += 1) {
    assert.equal(snap[`sess-${idx}`]?.lastStepIndex, idx + 1)
  }

  // Concurrent updates on the SAME session never regress a higher step index
  await Promise.all([
    new FileCursorStore(paths.cursorDir).setSessions('codex', [
      { sessionId: 'sess-race', lastStepIndex: 10, lastTurnId: 't10', updatedAt: '2026-01-02T00:00:00.000Z' },
    ]),
    new FileCursorStore(paths.cursorDir).setSessions('codex', [
      { sessionId: 'sess-race', lastStepIndex: 3, lastTurnId: 't3', updatedAt: '2026-01-02T00:00:00.000Z' },
    ]),
    new FileCursorStore(paths.cursorDir).setSessions('codex', [
      { sessionId: 'sess-race', lastStepIndex: 7, lastTurnId: 't7', updatedAt: '2026-01-02T00:00:00.000Z' },
    ]),
  ])
  assert.equal((await reader.getSession('codex', 'sess-race'))?.lastStepIndex, 10)
})
