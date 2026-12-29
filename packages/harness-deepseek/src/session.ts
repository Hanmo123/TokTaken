import { createHash } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import * as zlib from 'node:zlib'
import type { TelemetryRequestInput, TelemetryTurnIngestInput } from '@toktaken/shared'

export const id = 'deepseek-harness'
const hash = (text: string) => createHash('sha256').update(text).digest('hex').slice(0, 32)
const iso = (time: number) => new Date(time).toISOString()

// Each append can introduce another independent Zstandard frame. Some Node
// releases silently accept a partial last frame, so check block boundaries.
function frameEnd(buf: Buffer, pos: number) {
  if (buf.readUInt32LE(pos) !== 0xfd2fb528) throw Error('Invalid frame')
  const flags = buf.readUInt8(pos + 4)
  const single = Boolean(flags & 32)
  const dictionaryBytes = [0, 1, 2, 4][flags & 3]!
  const sizeBytes = [single ? 1 : 0, 2, 4, 8][flags >>> 6]!
  let next = pos + 5 + (single ? 0 : 1) + dictionaryBytes + sizeBytes
  for (;;) {
    const block = buf.readUIntLE(next, 3)
    const kind = (block >> 1) & 3
    if (kind === 3) throw Error('Reserved block type')
    next += 3 + (kind === 1 ? 1 : block >>> 3)
    if (block & 1) break
  }
  if (flags & 4) next += 4
  if (next > buf.length) throw Error('Incomplete frame')
  return next
}

function* lines(buf: Buffer) {
  const decoder = new TextDecoder('utf-8', { fatal: true })
  let tail = ''
  for (let offset = 0; offset < buf.length;) {
    const next = frameEnd(buf, offset)
    const frame = zlib.zstdDecompressSync(buf.subarray(offset, next))
    offset = next
    const rows = (tail + decoder.decode(frame, { stream: true })).split('\n')
    tail = rows.pop()!
    for (const row of rows) if (row.trim()) yield row
  }
  tail += decoder.decode()
  if (tail.trim()) yield tail
}

interface Route {
  model?: string
  provider?: string
}
type Usage = TelemetryRequestInput['usage'] & { totalTokens?: number }
interface StreamEntry {
  time?: number
  time0?: number
  dt?: number[]
  chunk?: { type: string; usage?: Usage; reason?: { kind?: string } }
}
interface Event {
  type: string
  seq: number
  time: number
  data: Route & {
    inherited?: boolean
    interrupted?: boolean
    reason?: { kind?: string }
    usage?: Usage
    stream?: StreamEntry[]
    message?: { source?: Route }
  }
}
interface Item {
  seq: number
  end: number
  request: TelemetryRequestInput
}
interface Turn {
  start: number
  seq: number
  items: Item[]
}
const identifier = (s: unknown, max: number) =>
  typeof s === 'string' && s.length <= max && /^[\w.:+/@-]+$/.test(s) ? s : undefined

function requestStatus(e: Event): TelemetryRequestInput['status'] {
  if (e.type === 'assistant/message' && e.data.interrupted) return 'cancelled'
  if (e.type !== 'assistant/attempt') return
  const finish = e.data.stream?.findLast((entry) => entry.chunk?.type === 'finish')
  return finish?.chunk?.reason?.kind === 'aborted' ? 'cancelled' : 'error'
}

function request(
  e: Event,
  route: Route,
  subagent: boolean,
  compactStart?: number
): Item | undefined {
  const x = e.data
  const sample = x.usage ?? x.stream?.findLast((s) => s.chunk?.type === 'usage')?.chunk?.usage
  if (!sample) return
  const {
    inputTokens,
    outputTokens,
    cacheReadTokens = 0,
    cacheWriteTokens = 0,
    totalTokens,
    reasoningTokens,
  } = sample
  const usage = { inputTokens, outputTokens, cacheReadTokens, cacheWriteTokens }
  const total = Object.values(usage).reduce((a, b) => a + b, 0)
  if (
    !Object.values(usage).every((n) => Number.isSafeInteger(n) && n >= 0) ||
    (reasoningTokens !== undefined &&
      (!Number.isSafeInteger(reasoningTokens) || reasoningTokens < 0 || reasoningTokens > outputTokens)) ||
    (totalTokens != null && total !== totalTokens)
  )
    throw Error('Invalid token usage')
  if (!total) return
  const compact = e.type === 'compaction/summary'
  const source = compact ? x : x.message?.source
  const model = identifier(source?.model ?? route.model, 128)
  const provider = identifier(source?.provider ?? route.provider, 64)
  if (!model) throw Error('Missing model')
  const first = x.stream?.[0]
  const last = x.stream?.at(-1)
  const streamEnd = last?.time ??
    (last?.time0 != null && last.dt ? last.dt.reduce((t, delta) => t + delta, last.time0) : undefined)
  const end = streamEnd ?? e.time
  const start = compact ? (compactStart ?? end)
    : streamEnd == null ? end : (first?.time ?? first?.time0 ?? end)
  const status = requestStatus(e)
  return {
    seq: e.seq,
    end,
    request: {
      model,
      ...(provider ? { provider } : {}),
      type: compact ? 'compact' : subagent ? 'subagent' : 'main',
      startedAt: iso(start),
      durationMs: Math.max(0, end - start),
      usage: reasoningTokens === undefined ? usage : { ...usage, reasoningTokens },
      ...(status ? { status } : {}),
    },
  }
}

export async function parseSession(file: string, filter?: string) {
  const rows = lines(await readFile(file))
  const header = JSON.parse(rows.next().value ?? '{}')
  if (
    header.type !== 'session' ||
    header.version !== 4 ||
    typeof header.id !== 'string' ||
    !header.id
  )
    throw Error('Invalid DSH header')
  const sessionId = 'dsh-' + hash(header.id)
  if (filter && filter !== sessionId && filter !== header.id) return
  const subagent = header.origin === 'subagent' || header.delegationDepth > 0
  const turns: (Turn & { end: number; status: NonNullable<TelemetryTurnIngestInput['status']> })[] =
    []
  let current: Turn | undefined
  let route: Route = {}
  let compactStart: number | undefined
  let cut = -1
  for (const line of rows) {
    const e: Event = JSON.parse(line)
    if (!Number.isSafeInteger(e.seq) || !Number.isSafeInteger(e.time)) throw Error('Invalid event')
    switch (e.type) {
      case 'session/end-seed':
        // Untagged boundaries are also written on ordinary session resume.
        if (e.data.inherited === true) cut = e.seq
        break
      case 'request/context':
      case 'model/selection':
        route = e.data
        break
      case 'turn/start':
        if (current) throw Error('Overlapping turns')
        current = { start: e.time, seq: e.seq, items: [] }
        compactStart = undefined
        break
      case 'compaction/start':
        compactStart = e.time
        break
      case 'compaction/end':
        compactStart = undefined
        break
      case 'compaction/summary':
      case 'assistant/message':
      case 'assistant/attempt': {
        const item = request(e, route, subagent, compactStart)
        if (!item) break
        item.request.requestId = 'dsh-' + hash(JSON.stringify([header.id, e.seq]))
        if (current) current.items.push(item)
        else if (e.type === 'compaction/summary')
          turns.push({
            start: compactStart ?? e.time,
            seq: e.seq,
            items: [item],
            end: e.time,
            status: 'completed',
          })
        else throw Error('Missing turn start')
        break
      }
      case 'turn/end': {
        const reason = e.data.reason?.kind ?? ''
        const status =
          reason === 'error'
            ? 'error'
            : ['interrupted', 'aborted', 'forked', 'cancelled'].includes(reason)
              ? 'cancelled'
              : 'completed'
        if (current) turns.push({ ...current, end: e.time, status })
        current = undefined
        break
      }
    }
  }
  if (header.isSeeded && cut < 0) throw Error('Missing inherited boundary')
  const parts: { seq: number; turn: TelemetryTurnIngestInput }[] = []
  // Only closed turns can be checkpointed. The API accepts 500 requests per turn.
  for (const t of turns) {
    const items = t.items.filter((item) => item.seq > cut)
    for (let n = 0; n < items.length; n += 500) {
      const part = items.slice(n, n + 500)
      const start = n === 0 && t.seq > cut ? t.start : Date.parse(part[0]!.request.startedAt!)
      const end = n + 500 >= items.length ? t.end : part.at(-1)!.end
      parts.push({
        seq: part.at(-1)!.seq,
        turn: {
          sessionId,
          turnId: sessionId + '-' + t.seq + '-' + n / 500,
          harness: id,
          startedAt: iso(start),
          endedAt: iso(end),
          durationMs: Math.max(0, end - start),
          status: t.status,
          requests: part.map((item) => item.request),
        },
      })
    }
  }
  return { sessionId, parts }
}
