import { readdir } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import * as zlib from 'node:zlib'
import type { HarnessAdapter, HarnessSyncOutput } from '@toktaken/harness-core'
import { id, parseSession } from './session.js'

async function sessions(root: string): Promise<string[]> {
  try {
    const entries = await readdir(root, { recursive: true, withFileTypes: true })
    return entries
      .filter((f) => f.isFile() && f.name === 'session.v4.jsonl.zstd')
      .map((f) => path.join(f.parentPath, f.name))
      .sort()
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return []
    throw error
  }
}

export function createDeepSeekAdapter(options: { homeDir?: string } = {}): HarnessAdapter {
  const displayName = 'DeepSeek Harness'
  const root = path.join(
    process.env.DSH_HOME || path.join(options.homeDir ?? os.homedir(), '.dsh'),
    'sessions'
  )
  const description = 'Historical sync only. Run toktaken sync dsh.'
  const unsupported = async (): Promise<never> => {
    throw new Error(description)
  }
  return {
    id,
    aliases: ['dsh'],
    displayName,
    description,
    supportedEvents: [],
    syncOnly: true,
    install: unsupported,
    uninstall: unsupported,
    handleHook: unsupported,
    async getStatus(opts) {
      const dataPath = opts?.dataDir ?? root
      return {
        harness: id,
        displayName,
        detected: (await sessions(dataPath)).length > 0,
        installed: false,
        dataPath,
        details: [description],
      }
    },
    async collectTurns(opts, { cursorStore, logger }) {
      const files = await sessions(opts.dataDir ?? root)
      const result: HarnessSyncOutput = {
        turns: [],
        cursorUpdates: [],
        scannedSessions: files.length,
      }
      if (typeof zlib.zstdDecompressSync !== 'function') {
        const skippedReason =
          'DeepSeek Harness requires Zstandard. Upgrade to Node.js 22.15+ or 24+.'
        logger.warn(skippedReason)
        return { ...result, scannedSessions: 0, skippedReason }
      }
      if (opts.since) result.partialCursorUpdates = []
      const updates = result.partialCursorUpdates ?? result.cursorUpdates
      const seen = new Set<string>()
      for (const [index, file] of files.entries()) {
        try {
          const scan = await opts.scanState?.inspect(file)
          if (scan?.mode === 'skip') continue
          // Keep JSON parsing errors out of logs: they can contain transcript excerpts.
          const session = await parseSession(file, opts.sessionId).catch(() => {
            logger.warn('Skipped unreadable DSH session. Retry sync after writes finish.', {
              index,
            })
            return undefined
          })
          if (!session) continue
          const { sessionId, parts } = session
          const cursor = opts.includeReported
            ? null
            : await (scan?.cursor(sessionId) ?? cursorStore.getSession(id, sessionId))
          let last = -1
          for (const { seq, turn } of parts) {
            if (seq <= (cursor?.lastStepIndex ?? -1) || seen.has(turn.turnId)) continue
            if (opts.since && Date.parse(turn.endedAt) < opts.since.getTime()) continue
            seen.add(turn.turnId)
            result.turns.push(turn)
            last = seq
          }
          if (last >= 0)
            updates.push({
              sessionId,
              lastStepIndex: last,
              updatedAt: new Date().toISOString(),
            })
          await scan?.stage(
            [
              {
                sessionId,
                cursor,
                update: last >= 0 ? updates.at(-1) : undefined,
              },
            ],
            session.pending
          )
        } finally {
          opts.onProgress?.({
            completed: index + 1,
            total: files.length,
            turnsFound: result.turns.length,
          })
        }
      }
      return result
    },
  }
}
