import { formatJsPluginVersionHeader, resolvePackageVersion } from '@toktaken/harness-core/hook'
import { PI_EXTENSION_MARKER, PI_HARNESS_ID } from './types.js'

const DEFAULT_PI_PLUGIN_VERSION = resolvePackageVersion(import.meta.url)

/**
 * Generates a zero-dependency, fail-open Pi auto-discovered extension (`.js`).
 *
 * - Streams real-time assistant `message_end` token usage directly over `node:net` to the
 *   singleton local `relay.sock` (1.5s in-memory coalescing, zero subprocess spawns per message!).
 * - Spawns `toktaken hook pi <agent_end|session_shutdown>` at turn/session end for durable turn accounting.
 */
export function buildPiExtensionSource(
  nodePath: string,
  cliEntryPath: string,
  pluginVersion = DEFAULT_PI_PLUGIN_VERSION
): string {
  const serializedNode = JSON.stringify(nodePath)
  const serializedCli = JSON.stringify(cliEntryPath)
  const serializedHarness = JSON.stringify(PI_HARNESS_ID)
  const versionHeader = formatJsPluginVersionHeader(pluginVersion)

  return `// ${PI_EXTENSION_MARKER}
${versionHeader}
// Managed by TokTaken harness reporter (${PI_HARNESS_ID}). Do not edit; re-run \`toktaken install ${PI_HARNESS_ID}\`.
import { spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import { existsSync } from 'node:fs'
import net from 'node:net'
import os from 'node:os'
import path from 'node:path'

const NODE_PATH = ${serializedNode}
const CLI_ENTRY_PATH = ${serializedCli}
const HARNESS_ID = ${serializedHarness}
const EFFORT_SUFFIXES = new Set(['none', 'low', 'medium', 'high', 'xhigh', 'max'])
const PROVIDER_PREFIXES = new Set([
  'google',
  'vertex',
  'anthropic',
  'openai',
  'deepseek',
  'openrouter',
  'bedrock',
  'azure',
  'xai',
  'mistral',
  'moonshot',
  'qwen',
])
const RETRY_DELAYS_MS = [25, 50, 100, 150, 200]

const pendingByProject = new Map()
let coalesceTimer = null
let lastRelaySpawnAt = 0

function isDisabled() {
  const raw = process.env.TOKTAKEN_DISABLED?.trim().toLowerCase()
  return raw === '1' || raw === 'true' || raw === 'yes'
}

function resolveCoalesceMs() {
  const raw = Number(process.env.TOKTAKEN_PLUGIN_COALESCE_MS)
  return Number.isFinite(raw) && raw > 0 ? Math.round(raw) : 1500
}

function resolveRelaySocketPath(env = process.env) {
  const homeDir = os.homedir()
  const stateRoot = env.TOKTAKEN_STATE_DIR?.trim()
    ? path.resolve(env.TOKTAKEN_STATE_DIR.trim())
    : path.join(env.XDG_STATE_HOME?.trim() || path.join(homeDir, '.local', 'state'), 'toktaken')
  const normalized = path.resolve(stateRoot)
  const hash = createHash('sha256').update(normalized).digest('hex').slice(0, 16)
  if (process.platform === 'win32') {
    return \`\\\\\\\\.\\\\pipe\\\\toktaken-relay-\${hash}\`
  }
  const candidate = path.join(normalized, 'relay.sock')
  if (Buffer.byteLength(candidate, 'utf8') > 90) {
    const tmpCandidate = path.join(os.tmpdir(), \`tt-relay-\${hash}.sock\`)
    return Buffer.byteLength(tmpCandidate, 'utf8') > 100
      ? \`/tmp/tt-relay-\${hash}.sock\`
      : tmpCandidate
  }
  return candidate
}

function toInt(value) {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 ? Math.round(value) : 0
}

function normalizeModel(rawModel) {
  let cleaned = typeof rawModel === 'string' ? rawModel.trim() : ''
  if (!cleaned) return 'unknown'
  const routeIdx = cleaned.indexOf('::')
  if (routeIdx > 0) {
    cleaned = cleaned.slice(0, routeIdx).trim() || 'unknown'
  }
  const slashIdx = cleaned.indexOf('/')
  if (slashIdx > 0) {
    const prefix = cleaned.slice(0, slashIdx).trim().toLowerCase()
    const rest = cleaned.slice(slashIdx + 1).trim()
    if (rest && PROVIDER_PREFIXES.has(prefix)) {
      cleaned = rest
    }
  }
  const parenMatch = /^(.*?)\\s*\\((none|low|medium|high|xhigh|max)\\)$/i.exec(cleaned)
  if (parenMatch?.[1]) {
    cleaned = parenMatch[1].trim()
  } else {
    const dashIdx = cleaned.lastIndexOf('-')
    if (dashIdx > 0) {
      const suffix = cleaned.slice(dashIdx + 1).toLowerCase()
      const base = cleaned.slice(0, dashIdx)
      if (EFFORT_SUFFIXES.has(suffix) && base.length >= 3) {
        cleaned = base
      }
    }
  }
  return cleaned.slice(0, 128) || 'unknown'
}

function inferSessionId(ctx) {
  const sm = ctx?.sessionManager
  const direct = typeof sm?.getSessionId === 'function' ? sm.getSessionId() : undefined
  if (typeof direct === 'string' && direct.trim()) return direct.trim()
  const sessionFile = typeof sm?.getSessionFile === 'function' ? sm.getSessionFile() : undefined
  if (typeof sessionFile === 'string' && sessionFile.trim()) {
    const base = path.basename(sessionFile.trim(), '.jsonl')
    const idx = base.indexOf('_')
    return idx > 0 && idx < base.length - 1 ? base.slice(idx + 1) : base
  }
  return 'pi-session'
}

function boundIdentifier(value, maxLength = 128) {
  if (value.length <= maxLength) return value
  const fullDigest = createHash('sha256').update(value).digest('hex')
  const colonIdx = value.indexOf(':')
  if (colonIdx > 0 && colonIdx <= 64) {
    const scoped = \`\${value.slice(0, colonIdx)}:h:\${fullDigest.slice(0, 24)}\`
    if (scoped.length <= maxLength) return scoped
  }
  const standalone = \`h:\${fullDigest.slice(0, 32)}\`
  if (standalone.length <= maxLength) return standalone
  return fullDigest.slice(0, Math.max(0, maxLength))
}

function resolveProjectKey(cwd) {
  if (typeof cwd !== 'string' || !cwd.trim()) return undefined
  const base = path.basename(path.resolve(cwd.trim()))
  return base && base !== '/' && base !== '.' ? base.slice(0, 128) : undefined
}

function sendNdjsonOnce(socketPath, payload) {
  return new Promise((resolve, reject) => {
    let settled = false
    const socket = net.createConnection(socketPath)
    socket.setEncoding('utf8')
    const finish = (err) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      try {
        socket.destroy()
      } catch {}
      if (err) reject(err)
      else resolve()
    }
    const timer = setTimeout(() => finish(new Error('timeout')), 400)
    timer.unref?.()
    let buf = ''
    socket.on('connect', () => {
      socket.write(\`\${JSON.stringify(payload)}\\n\`)
    })
    socket.on('data', (chunk) => {
      buf += chunk
      if (buf.includes('\\n')) finish(null)
    })
    socket.on('error', (err) => finish(err))
    socket.on('close', () => finish(settled ? null : new Error('closed')))
  })
}

function maybeSpawnRelay() {
  const now = Date.now()
  if (now - lastRelaySpawnAt < 3000) return false
  if (!existsSync(NODE_PATH) || !existsSync(CLI_ENTRY_PATH)) return false
  lastRelaySpawnAt = now
  try {
    const child = spawn(NODE_PATH, [CLI_ENTRY_PATH, 'relay', 'serve', '--quiet'], {
      detached: true,
      stdio: 'ignore',
      env: process.env,
    })
    child.on('error', () => {})
    child.unref()
    return true
  } catch {
    return false
  }
}

async function sendBatchesToRelay(batches) {
  if (!batches.length || isDisabled()) return
  const socketPath = resolveRelaySocketPath()
  const message = { type: 'realtime', batches }
  try {
    await sendNdjsonOnce(socketPath, message)
    return
  } catch (err) {
    const code = err?.code
    if (code !== 'ENOENT' && code !== 'ECONNREFUSED') return
    if (!maybeSpawnRelay()) return
  }
  for (const waitMs of RETRY_DELAYS_MS) {
    await new Promise((r) => {
      const t = setTimeout(r, waitMs)
      t.unref?.()
    })
    try {
      await sendNdjsonOnce(socketPath, message)
      return
    } catch (retryErr) {
      const code = retryErr?.code
      if (code !== 'ENOENT' && code !== 'ECONNREFUSED') return
    }
  }
}

function flushCoalescedRealtime() {
  if (coalesceTimer) {
    clearTimeout(coalesceTimer)
    coalesceTimer = null
  }
  if (pendingByProject.size === 0) return
  const batches = []
  for (const [projectKey, map] of pendingByProject.entries()) {
    const requests = Array.from(map.values())
    for (let i = 0; i < requests.length; i += 100) {
      batches.push({
        harness: HARNESS_ID,
        ...(projectKey ? { projectKey } : {}),
        requests: requests.slice(i, i + 100),
      })
    }
  }
  pendingByProject.clear()
  void sendBatchesToRelay(batches).catch(() => {})
}

function queuePiMessageEnd(event, ctx) {
  try {
    if (isDisabled()) return
    const msg = event?.message
    if (!msg || msg.role !== 'assistant' || !msg.usage) return
    const inputTokens = toInt(msg.usage.input)
    const outputTokens = toInt(msg.usage.output)
    const cacheReadTokens = toInt(msg.usage.cacheRead)
    const cacheWriteTokens = toInt(msg.usage.cacheWrite)
    if (inputTokens + outputTokens + cacheReadTokens + cacheWriteTokens <= 0) return

    const sessionId = inferSessionId(ctx)
    const idSuffix = msg.responseId || event?.id || msg.id || msg.timestamp || Date.now()
    const requestId = boundIdentifier(\`\${sessionId}:\${idSuffix}\`, 128)
    const model = normalizeModel(msg.model || ctx?.model?.id || 'unknown')
    const projectKey = resolveProjectKey(ctx?.cwd) ?? ''
    const occurredAt =
      typeof msg.timestamp === 'number' && Number.isFinite(msg.timestamp) && msg.timestamp > 0
        ? msg.timestamp
        : Date.now()

    let group = pendingByProject.get(projectKey)
    if (!group) {
      group = new Map()
      pendingByProject.set(projectKey, group)
    }
    group.set(requestId, {
      requestId,
      model,
      inputTokens,
      outputTokens,
      ...(cacheReadTokens > 0 ? { cacheReadTokens } : {}),
      ...(cacheWriteTokens > 0 ? { cacheWriteTokens } : {}),
      occurredAt,
    })

    if (!coalesceTimer) {
      coalesceTimer = setTimeout(flushCoalescedRealtime, resolveCoalesceMs())
      coalesceTimer.unref?.()
    }
  } catch {
    // Fail open: never interfere with Pi execution.
  }
}

function reportPiHook(eventName, ctx) {
  try {
    flushCoalescedRealtime()
    if (!existsSync(NODE_PATH) || !existsSync(CLI_ENTRY_PATH)) return
    const sessionManager = ctx?.sessionManager
    const sessionFile =
      typeof sessionManager?.getSessionFile === 'function'
        ? sessionManager.getSessionFile()
        : undefined
    const sessionId =
      typeof sessionManager?.getSessionId === 'function'
        ? sessionManager.getSessionId()
        : undefined
    if (!sessionFile && !sessionId) return

    const payload = JSON.stringify({
      event: eventName,
      ...(sessionId ? { sessionId } : {}),
      ...(sessionFile ? { sessionFile } : {}),
      ...(typeof ctx?.cwd === 'string' && ctx.cwd ? { cwd: ctx.cwd } : {}),
      ...(typeof ctx?.model?.id === 'string' && ctx.model.id ? { model: ctx.model.id } : {}),
      ...(typeof ctx?.model?.provider === 'string' && ctx.model.provider
        ? { provider: ctx.model.provider }
        : {}),
      ...(typeof ctx?.thinkingLevel === 'string' && ctx.thinkingLevel
        ? { thinkingLevel: ctx.thinkingLevel }
        : {}),
    })

    const child = spawn(NODE_PATH, [CLI_ENTRY_PATH, 'hook', HARNESS_ID, eventName], {
      detached: true,
      stdio: ['pipe', 'ignore', 'ignore'],
      env: process.env,
    })
    child.on('error', () => {})
    if (child.stdin) {
      child.stdin.on('error', () => {})
      child.stdin.end(payload)
    }
    child.unref()
  } catch {
    // Fail open: never interfere with Pi execution.
  }
}

export default function toktakenTelemetryExtension(pi) {
  if (!pi || typeof pi.on !== 'function') return
  pi.on('message_end', (event, ctx) => {
    queuePiMessageEnd(event, ctx)
  })
  pi.on('agent_end', (_event, ctx) => {
    reportPiHook('agent_end', ctx)
  })
  pi.on('session_shutdown', (_event, ctx) => {
    reportPiHook('session_shutdown', ctx)
  })
}
`
}
