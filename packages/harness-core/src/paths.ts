import crypto from 'node:crypto'
import os from 'node:os'
import path from 'node:path'
import type { ReporterPaths } from './types.js'

export interface PathOptions {
  homeDir?: string
  env?: NodeJS.ProcessEnv
  platform?: NodeJS.Platform
}

/**
 * Resolves the local IPC endpoint (`relay.sock` or Windows named pipe) for the singleton relay.
 *
 * Unix domain sockets have a hard OS `sun_path` limit (104 bytes on macOS/BSD, 108 on Linux).
 * When `<stateDir>/relay.sock` exceeds 90 UTF-8 bytes (e.g. deep temp directories), falls back
 * deterministically to `<os.tmpdir()>/tt-relay-<sha256(stateDir)[0..16]>.sock`.
 */
export function resolveRelaySocketPath(
  stateDir: string,
  platform: NodeJS.Platform = process.platform
): string {
  const paths = platform === 'win32' ? path.win32 : path.posix
  const normalizedStateDir = paths.resolve(stateDir)
  const hash = crypto
    .createHash('sha256')
    .update(normalizedStateDir)
    .digest('hex')
    .slice(0, 16)

  if (platform === 'win32') {
    return `\\\\.\\pipe\\toktaken-relay-${hash}`
  }

  const candidatePath = paths.join(normalizedStateDir, 'relay.sock')
  if (Buffer.byteLength(candidatePath, 'utf8') > 90) {
    const tmpDir = process.platform === 'win32' ? '/tmp' : os.tmpdir()
    const tmpCandidate = paths.join(tmpDir, `tt-relay-${hash}.sock`)
    if (Buffer.byteLength(tmpCandidate, 'utf8') > 100) {
      return `/tmp/tt-relay-${hash}.sock`
    }
    return tmpCandidate
  }

  return candidatePath
}

/**
 * Resolves XDG-compliant local configuration and state directories for TokTaken reporter.
 */
export function resolveReporterPaths(options: PathOptions = {}): ReporterPaths {
  const env = options.env ?? process.env
  const homeDir = options.homeDir ?? os.homedir()
  const platform = options.platform ?? process.platform

  const configRoot = env.TOKTAKEN_CONFIG_DIR?.trim()
    ? path.resolve(env.TOKTAKEN_CONFIG_DIR.trim())
    : path.join(env.XDG_CONFIG_HOME?.trim() || path.join(homeDir, '.config'), 'toktaken')

  const stateRoot = env.TOKTAKEN_STATE_DIR?.trim()
    ? path.resolve(env.TOKTAKEN_STATE_DIR.trim())
    : path.join(
        env.XDG_STATE_HOME?.trim() || path.join(homeDir, '.local', 'state'),
        'toktaken'
      )

  return {
    configDir: configRoot,
    configFile: path.join(configRoot, 'config.json'),
    stateDir: stateRoot,
    spoolDir: path.join(stateRoot, 'spool'),
    deadLetterDir: path.join(stateRoot, 'dead-letter'),
    cursorDir: path.join(stateRoot, 'cursors'),
    scanStateDir: path.join(stateRoot, 'scan-state'),
    realtimeCursorDir: path.join(stateRoot, 'realtime-cursors'),
    relaySocketPath: resolveRelaySocketPath(stateRoot, platform),
    logDir: path.join(stateRoot, 'logs'),
    logFile: path.join(stateRoot, 'logs', 'reporter.log'),
  }
}

/** Supply a stable local upstream/account ID, independent of credentials and URLs. */
export function resolveMaskKeyPath(upstreamId: string, options: PathOptions = {}): string {
  if (!/^[a-zA-Z0-9_-]+$/.test(upstreamId) || /^(con|prn|aux|nul|com\d|lpt\d)$/i.test(upstreamId)) {
    throw new Error('Invalid local upstream ID')
  }
  return path.join(resolveReporterPaths(options).configDir, 'privacy', upstreamId, 'mask.key')
}
