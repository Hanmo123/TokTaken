import { execFile } from 'node:child_process'
import { existsSync } from 'node:fs'
import { chmod, mkdir, readdir, readFile, rm, stat, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import {
  evaluatePluginVersionStatus,
  extractPluginVersionFromContent,
  identifyHookRuntime,
  formatPluginVersionDetail,
  resolvePackageVersion,
  resolvePluginVersion,
  type CursorStoreLike,
  type HarnessAdapter,
  type HarnessHookContext,
  type HarnessHookOutput,
  type HarnessInstallOptions,
  type HarnessInstallResult,
  type HarnessStatusInfo,
  type HarnessStatusOptions,
  type HarnessSyncOptions,
  type HarnessSyncOutput,
  type HarnessUninstallResult,
  type ReporterLogger,
  type SessionCursor,
} from '@toktaken/harness-core'
import type { TelemetryTurnIngestInput } from '@toktaken/shared'
import { buildPiExtensionSource } from './extension.js'
import {
  extractPiSessionMeta,
  extractTurnsFromPiSession,
  parsePiSessionFile,
} from './session-parser.js'
import {
  PI_EXTENSION_FILENAME,
  PI_EXTENSION_MARKER,
  PI_HARNESS_ID,
  PI_HOOK_EVENTS,
  type PiHookStdin,
} from './types.js'

const execFileAsync = promisify(execFile)
const ADAPTER_PLUGIN_VERSION = resolvePackageVersion(import.meta.url)

export interface PiAdapterOptions {
  homeDir?: string
  /** Pi agent dir override (defaults to $PI_CODING_AGENT_DIR or ~/.pi/agent). */
  agentDir?: string
  /** Binary name used for version detection; null disables detection. */
  binaryName?: string | null
}

/**
 * Pi coding agent telemetry adapter (`@earendil-works/pi-coding-agent` / `@mariozechner/pi-coding-agent`).
 * Installs an auto-discovered fail-open extension in `~/.pi/agent/extensions/toktaken-telemetry.js`
 * and supports incremental offline sync over `~/.pi/agent/sessions/`.
 */
export class PiHarnessAdapter implements HarnessAdapter {
  readonly id = PI_HARNESS_ID
  readonly displayName = 'Pi'
  readonly description = 'Pi coding agent (auto-discovered agent_end / session_shutdown extension)'
  readonly supportedEvents = PI_HOOK_EVENTS
  readonly defaultHookStdout: Record<string, unknown> = {}

  private readonly agentDir: string
  private readonly binaryName: string | null
  private cachedVersion: string | undefined

  constructor(options: PiAdapterOptions = {}) {
    const envDir = options.homeDir ? undefined : process.env.PI_CODING_AGENT_DIR?.trim()
    this.agentDir = path.resolve(
      options.agentDir ?? (envDir || path.join(options.homeDir ?? os.homedir(), '.pi', 'agent'))
    )
    this.binaryName = options.binaryName === undefined ? 'pi' : options.binaryName
  }

  getAgentDir(): string {
    return this.agentDir
  }

  getExtensionsDir(targetDir?: string): string {
    return targetDir ? path.resolve(targetDir) : path.join(this.agentDir, 'extensions')
  }

  getExtensionPath(targetDir?: string): string {
    return path.join(this.getExtensionsDir(targetDir), PI_EXTENSION_FILENAME)
  }

  getDefaultSessionsDir(): string {
    return path.join(this.agentDir, 'sessions')
  }

  async getStatus(options?: HarnessStatusOptions): Promise<HarnessStatusInfo> {
    const extensionPath = this.getExtensionPath(options?.targetDir)
    const dataPath = options?.dataDir ? path.resolve(options.dataDir) : this.getDefaultSessionsDir()
    const bundledPluginVersion = resolvePluginVersion(
      options?.expectedPluginVersion,
      ADAPTER_PLUGIN_VERSION
    )
    const version = await this.detectBinaryVersion()
    const details: string[] = []
    if (version) details.push(`binary=pi v${version}`)
    details.push(`dataDir=${dataPath}${existsSync(dataPath) ? '' : ' (not found)'}`)

    const extState = await readManagedExtensionState(extensionPath)
    const installed = extState.installed
    details.push(
      installed
        ? `extension installed (${extensionPath})`
        : `extension not installed (${extensionPath})`
    )

    let versionMeta:
      | {
          installedPluginVersion: string | null
          bundledPluginVersion: string
          pluginUpdateAvailable: boolean
        }
      | {
          bundledPluginVersion: string
          pluginUpdateAvailable: false
        }

    if (installed) {
      const versionEval = evaluatePluginVersionStatus(
        extState.pluginVersion,
        bundledPluginVersion
      )
      details.push(formatPluginVersionDetail(versionEval))
      versionMeta = versionEval
    } else {
      versionMeta = {
        bundledPluginVersion,
        pluginUpdateAvailable: false,
      }
    }

    return {
      harness: this.id,
      displayName: this.displayName,
      detected: Boolean(version) || installed || existsSync(dataPath),
      configDirOnly: !version && !installed && !existsSync(dataPath) && existsSync(this.agentDir),
      installed,
      ...(version ? { version } : {}),
      ...versionMeta,
      hookRuntime: extState.hookRuntime,
      installPath: extensionPath,
      dataPath,
      details,
    }
  }

  async install(options: HarnessInstallOptions): Promise<HarnessInstallResult> {
    const extensionPath = this.getExtensionPath(options.targetDir)
    const pluginVersion = resolvePluginVersion(options.pluginVersion, ADAPTER_PLUGIN_VERSION)
    await mkdir(path.dirname(extensionPath), { recursive: true, mode: 0o755 })
    const source = buildPiExtensionSource(options.nodePath, options.cliEntryPath, pluginVersion)
    await writeFile(extensionPath, source, { encoding: 'utf8', mode: 0o644 })
    await chmod(extensionPath, 0o644)

    return {
      harness: this.id,
      installed: true,
      targetPath: extensionPath,
      details: [
        `Wrote auto-discovered Pi telemetry extension: ${extensionPath}`,
        'Hooks agent_end and session_shutdown (run /reload in active Pi sessions to load immediately)',
      ],
    }
  }

  async uninstall(options?: { targetDir?: string }): Promise<HarnessUninstallResult> {
    const extensionPath = this.getExtensionPath(options?.targetDir)
    const existed = existsSync(extensionPath)
    if (existed) {
      await rm(extensionPath, { force: true })
    }
    return {
      harness: this.id,
      removed: existed,
      targetPath: extensionPath,
      details: [
        existed
          ? `Removed Pi telemetry extension: ${extensionPath}`
          : `Pi telemetry extension was not present: ${extensionPath}`,
      ],
    }
  }

  async handleHook(ctx: HarnessHookContext): Promise<HarnessHookOutput> {
    const stdoutJson: Record<string, unknown> = {}
    try {
      const payload = parseHookStdin(ctx.rawStdin)
      if (!payload) {
        ctx.logger.debug('Pi hook invoked with empty or invalid stdin', { event: ctx.event })
        return { turns: [], stdoutJson }
      }

      const rawSessionFile = payload.sessionFile?.trim()
      const sessionId = payload.sessionId?.trim()
      const sessionFile =
        rawSessionFile && existsSync(rawSessionFile)
          ? rawSessionFile
          : sessionId
            ? await this.findSessionFileById(sessionId)
            : undefined

      if (!sessionFile || !existsSync(sessionFile)) {
        ctx.logger.debug('Pi session JSONL not found for hook invocation', {
          event: ctx.event,
          sessionId,
          rawSessionFile,
        })
        return { turns: [], stdoutJson }
      }

      const lines = await parsePiSessionFile(sessionFile)
      if (lines.length === 0) {
        return { turns: [], stdoutJson }
      }

      const meta = extractPiSessionMeta(lines, {
        ...(sessionId ? { fallbackSessionId: sessionId } : {}),
        ...(payload.cwd?.trim() ? { fallbackCwd: payload.cwd.trim() } : {}),
      })
      const resolvedSessionId =
        meta.sessionId ?? sessionId ?? inferSessionIdFromFilename(sessionFile)
      const [cursor, version] = await Promise.all([
        ctx.cursorStore.getSession(this.id, resolvedSessionId),
        this.detectBinaryVersion(),
      ])

      const extracted = extractTurnsFromPiSession(lines, {
        fallbackSessionId: resolvedSessionId,
        harness: this.id,
        ...(version ? { harnessVersion: version } : {}),
        ...(payload.cwd?.trim() ? { fallbackCwd: payload.cwd.trim() } : {}),
        ...(cursor ? { afterLineIndex: cursor.lastStepIndex } : {}),
        finalizeLastTurn: true,
      })

      const cursorUpdates: SessionCursor[] = []
      if (extracted.highestReportedLineIndex !== null) {
        const lastTurn = extracted.turns[extracted.turns.length - 1]
        cursorUpdates.push({
          sessionId: resolvedSessionId,
          lastStepIndex: extracted.highestReportedLineIndex,
          ...(lastTurn ? { lastTurnId: lastTurn.turnId } : {}),
          updatedAt: ctx.now.toISOString(),
        })
      }

      return {
        turns: extracted.turns,
        stdoutJson,
        ...(cursorUpdates.length > 0 ? { cursorUpdates } : {}),
      }
    } catch (error) {
      ctx.logger.warn('Pi hook processing failed (failed open)', {
        event: ctx.event,
        error: error instanceof Error ? error.message : String(error),
      })
      return { turns: [], stdoutJson }
    }
  }

  async collectTurns(
    options: HarnessSyncOptions,
    deps: { cursorStore: CursorStoreLike; logger: ReporterLogger }
  ): Promise<HarnessSyncOutput> {
    const root = options.dataDir ? path.resolve(options.dataDir) : this.getDefaultSessionsDir()
    if (!existsSync(root)) {
      return { turns: [], scannedSessions: 0, cursorUpdates: [] }
    }

    const now = new Date()
    const version = await this.detectBinaryVersion()
    const turns: TelemetryTurnIngestInput[] = []
    const cursorUpdates: SessionCursor[] = []
    const seenSessions = new Set<string>()
    let scannedSessions = 0

    const files = await walkJsonlFiles(root)
    const totalFiles = files.length
    if (totalFiles > 0) {
      options.onProgress?.({ completed: 0, total: totalFiles, turnsFound: 0 })
    }

    for (const [idx, filePath] of files.entries()) {
      try {
        const inferredId = inferSessionIdFromFilename(filePath)
        if (options.sessionId && inferredId !== options.sessionId) continue

        const fileStat = await stat(filePath).catch(() => null)
        if (!fileStat) continue
        if (options.since && fileStat.mtime < options.since) continue

        const scan = await options.scanState?.inspect(filePath)
        if (scan?.mode === 'skip') {
          const known = scan.previous?.cursors[0]?.sessionId
          if (known && !seenSessions.has(known)) {
            seenSessions.add(known)
            scannedSessions++
          }
          continue
        }
        const lines = await parsePiSessionFile(filePath)
        if (lines.length === 0) continue

        const meta = extractPiSessionMeta(lines, { fallbackSessionId: inferredId })
        const sessionId = meta.sessionId ?? inferredId
        if (options.sessionId && sessionId !== options.sessionId) continue
        if (seenSessions.has(sessionId)) continue
        seenSessions.add(sessionId)
        scannedSessions += 1

        const cursor = options.includeReported
          ? null
          : await (scan?.cursor(sessionId) ?? deps.cursorStore.getSession(this.id, sessionId))

        const extracted = extractTurnsFromPiSession(lines, {
          fallbackSessionId: sessionId,
          harness: this.id,
          ...(version ? { harnessVersion: version } : {}),
          ...(cursor ? { afterLineIndex: cursor.lastStepIndex } : {}),
        })

        const filteredTurns = options.since
          ? extracted.turns.filter((turn) => Date.parse(turn.endedAt) >= options.since!.getTime())
          : extracted.turns
        if (filteredTurns.length > 0) {
          turns.push(...filteredTurns)
        }

        if (extracted.highestReportedLineIndex !== null) {
          const lastTurn = extracted.turns[extracted.turns.length - 1]
          cursorUpdates.push({
            sessionId,
            lastStepIndex: extracted.highestReportedLineIndex,
            ...(lastTurn ? { lastTurnId: lastTurn.turnId } : {}),
            updatedAt: now.toISOString(),
          })
        }
        await scan?.stage(
          [
            {
              sessionId,
              cursor,
              update: extracted.turns.length ? cursorUpdates.at(-1) : undefined,
            },
          ],
          extracted.pendingTurns > 0
        )
      } finally {
        options.onProgress?.({
          completed: idx + 1,
          total: totalFiles,
          turnsFound: turns.length,
        })
      }
    }

    deps.logger.debug('Collected Pi turns during sync', {
      harness: this.id,
      scannedSessions,
      turns: turns.length,
    })

    return {
      turns,
      scannedSessions,
      ...(options.since
        ? { cursorUpdates: [], partialCursorUpdates: cursorUpdates }
        : { cursorUpdates }),
    }
  }

  private async findSessionFileById(sessionId: string): Promise<string | undefined> {
    const root = this.getDefaultSessionsDir()
    if (!existsSync(root)) return undefined
    const files = await walkJsonlFiles(root)
    return files.find((filePath) => path.basename(filePath).includes(sessionId))
  }

  private async detectBinaryVersion(): Promise<string | undefined> {
    if (this.cachedVersion !== undefined) return this.cachedVersion || undefined
    if (!this.binaryName) {
      this.cachedVersion = ''
      return undefined
    }
    try {
      const { stdout } = await execFileAsync(this.binaryName, ['--version'], { timeout: 2_000 })
      const match = /\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?/.exec(stdout.trim())
      this.cachedVersion = match?.[0] ?? stdout.trim().split(/\s+/).pop() ?? ''
    } catch {
      this.cachedVersion = ''
    }
    return this.cachedVersion || undefined
  }
}

export function createPiAdapter(options: PiAdapterOptions = {}): PiHarnessAdapter {
  return new PiHarnessAdapter(options)
}

async function readManagedExtensionState(
  extensionPath: string
): Promise<{ installed: boolean; pluginVersion: string | null; hookRuntime?: HarnessStatusInfo['hookRuntime'] }> {
  try {
    const content = await readFile(extensionPath, 'utf8')
    if (!content.includes(PI_EXTENSION_MARKER)) {
      return { installed: false, pluginVersion: null }
    }
    return {
      installed: true,
      pluginVersion: extractPluginVersionFromContent(content),
      hookRuntime: identifyHookRuntime(content),
    }
  } catch {
    return { installed: false, pluginVersion: null }
  }
}

function parseHookStdin(raw: string): PiHookStdin | null {
  const trimmed = raw.trim()
  if (!trimmed) return null
  try {
    const parsed = JSON.parse(trimmed) as unknown
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? (parsed as PiHookStdin)
      : null
  } catch {
    return null
  }
}

async function walkJsonlFiles(rootDir: string): Promise<string[]> {
  const out: string[] = []
  const stack: string[] = [rootDir]
  while (stack.length > 0) {
    const dir = stack.pop()!
    const entries = await readdir(dir, { withFileTypes: true }).catch(() => [])
    for (const entry of entries) {
      const fullPath = path.join(dir, entry.name)
      if (entry.isDirectory()) {
        stack.push(fullPath)
      } else if (entry.isFile() && entry.name.endsWith('.jsonl')) {
        out.push(fullPath)
      }
    }
  }
  return out
}

function inferSessionIdFromFilename(filePath: string): string {
  const base = path.basename(filePath, '.jsonl')
  const underscoreIdx = base.indexOf('_')
  if (underscoreIdx > 0 && underscoreIdx < base.length - 1) {
    return base.slice(underscoreIdx + 1)
  }
  return base
}
