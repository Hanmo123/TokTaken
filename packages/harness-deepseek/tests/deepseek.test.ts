import assert from 'node:assert/strict'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { test, type TestContext } from 'node:test'
import * as zlib from 'node:zlib'
import { FileCursorStore } from '@toktaken/harness-core'
import { createDeepSeekAdapter } from '../src/index.js'

const skip = typeof zlib.zstdCompressSync !== 'function'
const message = {
  message: {
    content: 'private prompt',
    source: { model: 'deepseek-flash', provider: 'deepseek-official' },
  },
  usage: { inputTokens: 2, outputTokens: 3, cacheReadTokens: 10, totalTokens: 15 },
}
async function fixture(t: TestContext, events: [string, unknown?][], seeded = false) {
  const root = await mkdtemp(path.join(os.tmpdir(), 'dsh-test-'))
  t.after(() => rm(root, { recursive: true, force: true }))
  const header = {
    type: 'session',
    id: 'private-id',
    version: 4,
    isSeeded: seeded,
    origin: seeded ? 'subagent' : 'main',
  }
  const rows = [
    header,
    ...events.map(([type, data = {}], i) => ({ type, data, seq: i + 1, time: 1700000000000 + i })),
  ]
  const file = path.join(root, 'session.v4.jsonl.zstd')
  const frames = rows.map((row) => zlib.zstdCompressSync(JSON.stringify(row) + '\n'))
  await writeFile(file, Buffer.concat(frames))
  const adapter = createDeepSeekAdapter()
  const cursorStore = new FileCursorStore(path.join(root, 'state'))
  const warnings: string[] = []
  const logger = {
    debug() {},
    info() {},
    error() {},
    warn(m: string) {
      warnings.push(m)
    },
  }
  return {
    file,
    frames,
    warnings,
    store: cursorStore,
    scan: (opts = {}) => adapter.collectTurns!({ dataDir: root, ...opts }, { cursorStore, logger }),
  }
}

test(
  'skip inherited requests, retain resumed usage, redact content and honor cursors',
  { skip },
  async (t) => {
    const f = await fixture(
      t,
      [
        ['turn/start'],
        ['assistant/message', message],
        ['turn/end'],
        ['session/end-seed', { inherited: true }],
        ['turn/start'],
        ['assistant/message', message],
        ['assistant/attempt'],
        ['turn/end'],
        ['session/end-seed'],
        ['turn/start'],
        ['assistant/message', message],
      ],
      true
    )
    const result = await f.scan({ sessionId: 'private-id' })
    assert.equal(result.turns.length, 1)
    const turn = result.turns[0]!
    assert.equal(turn.requests.length, 1)
    assert.equal(turn.requests[0]?.type, 'subagent')
    assert.deepEqual(turn.requests[0]?.usage, {
      inputTokens: 2,
      outputTokens: 3,
      cacheReadTokens: 10,
      cacheWriteTokens: 0,
    })
    assert.doesNotMatch(JSON.stringify(result), /private/)
    assert.equal((await f.scan({ since: new Date(0) })).cursorUpdates.length, 0)
    assert.equal((await f.scan({ sessionId: 'different' })).turns.length, 0)
    await f.store.setSessions('deepseek-harness', result.cursorUpdates)
    assert.equal((await f.scan()).turns.length, 0)
    assert.deepEqual((await f.scan({ includeReported: true })).turns, result.turns)
  }
)

test('bound request count and preserve compaction usage and stable IDs', { skip }, async (t) => {
  const events: [string, unknown?][] = [['turn/start']]
  for (let i = 0; i < 500; i++) events.push(['assistant/message', message])
  events.push(
    ['compaction/start'],
    ['compaction/summary', { model: 'deepseek-flash', usage: message.usage }],
    ['turn/end']
  )
  const f = await fixture(t, events)
  const { turns } = await f.scan()
  assert.deepEqual(
    turns.map((turn) => turn.requests.length),
    [500, 1]
  )
  assert.notEqual(turns[0]?.turnId, turns[1]?.turnId)
  assert.equal(turns[1]?.requests[0]?.type, 'compact')
  assert.equal(new Set(turns.flatMap((turn) => turn.requests.map((r) => r.requestId))).size, 501)
  assert.deepEqual((await f.scan()).turns, turns)
})

test('count failed attempts and retries once across cursor commits', { skip }, async (t) => {
  const sample = (outputTokens: number) => ({
    time: 1700000000000,
    chunk: { type: 'usage', usage: { inputTokens: 2, outputTokens } },
  })
  const f = await fixture(t, [
    ['request/context', message.message.source],
    ['turn/start'],
    ['assistant/attempt', { stream: [sample(1), sample(6)] }],
    ['assistant/message', {
      ...message,
      usage: { inputTokens: 2, outputTokens: 8 },
      stream: [sample(7)],
    }],
    ['turn/end'],
  ])
  const result = await f.scan()
  const requests = result.turns[0]!.requests
  assert.equal(requests.length, 2)
  assert.equal(requests[0]!.status, 'error')
  assert.deepEqual(requests.map(({ usage }) => usage.inputTokens + usage.outputTokens), [8, 10])
  assert.notEqual(requests[0]!.requestId, requests[1]!.requestId)
  await f.store.setSessions('deepseek-harness', result.cursorUpdates)
  assert.deepEqual((await f.scan()).turns, [])
})

test('distinguish failed attempts from cancellations within a turn', { skip }, async (t) => {
  const attempt = (kind: 'error' | 'aborted') => ({
    stream: [
      { type: 'chunk', time: 1700000000000, chunk: { type: 'usage', usage: message.usage } },
      { type: 'chunk', time: 1700000000001, chunk: { type: 'finish', reason: { kind } } },
    ],
  })
  const f = await fixture(t, [
    ['turn/start'],
    ['request/context', message.message.source],
    ['assistant/attempt', attempt('error')],
    ['llm/retry-started'],
    ['assistant/attempt', attempt('aborted')],
    ['turn/end', { reason: { kind: 'aborted' } }],
    ['turn/start'],
    ['assistant/message', { ...message, interrupted: true }],
    ['turn/end', { reason: { kind: 'aborted' } }],
  ])
  const { turns, cursorUpdates } = await f.scan()
  assert.deepEqual(turns.map((turn) => turn.status), ['cancelled', 'cancelled'])
  const requests = turns.flatMap((turn) => turn.requests)
  assert.deepEqual(requests.map((req) => req.status), ['error', 'cancelled', 'cancelled'])
  assert.deepEqual(requests.map((req) => req.usage.cacheReadTokens), [10, 10, 10])
  await f.store.setSessions('deepseek-harness', cursorUpdates)
  assert.deepEqual((await f.scan()).turns, [])
})

test('measure both edges of compressed streams and retain reasoning as output', { skip }, async (t) => {
  const time = 1700000000000
  const start = { type: 'text-chunks', time0: time, dt: [3, 7] }
  const end = { type: 'tool-call-chunks', time0: time + 10, dt: [4, 6] }
  const usage = { inputTokens: 2, outputTokens: 6, reasoningTokens: 3, totalTokens: 8 }
  const f = await fixture(t, [
    ['turn/start'],
    ['assistant/message', { ...message, usage, stream: [start, end] }],
    ['assistant/message', { ...message, stream: [start, { time: time + 20 }] }],
    ['assistant/message', { ...message, stream: [{ time }, { ...end, type: 'reasoning-chunks' }] }],
    ['turn/end'],
  ])
  const requests = (await f.scan()).turns[0]!.requests
  assert.deepEqual(requests.map((r) => r.durationMs), [20, 20, 20])
  assert.equal(requests[0]!.usage.reasoningTokens, 3)
  assert.equal(requests[0]!.usage.outputTokens, 6)
})

test('invalid reasoning counts cannot advance the cursor', { skip }, async (t) => {
  for (const reasoningTokens of [-1, 1.5, 4]) {
    const f = await fixture(t, [
      ['turn/start'],
      ['assistant/message', { ...message, usage: { ...message.usage, reasoningTokens } }],
      ['turn/end'],
    ])
    assert.deepEqual((await f.scan()).cursorUpdates, [])
    assert.equal(f.warnings.length, 1)
  }
})

test('a partial append never checkpoints an unreadable session', { skip }, async (t) => {
  const f = await fixture(t, [['turn/start'], ['assistant/message', message], ['turn/end']])
  await writeFile(f.file, Buffer.concat(f.frames).subarray(0, -1))
  const result = await f.scan()
  assert.equal(result.turns.length, 0)
  assert.equal(result.cursorUpdates.length, 0)
  assert.equal(f.warnings.length, 1)
})
