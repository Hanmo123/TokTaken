import { spawn } from 'node:child_process'
import { createInterface } from 'node:readline'
import type { CodexHarnessAdapter } from '@toktaken/harness-codex'
import { CLI_VERSION } from './ui.js'

/** Use a fresh, short-lived stdio session so each read sees the on-disk configuration. */
export async function codexRequest<T>(
  adapter: CodexHarnessAdapter,
  method: 'hooks/list' | 'config/batchWrite',
  params: object
): Promise<T> {
  const binary = await adapter.resolveBinary()
  if (!binary) throw new Error('Codex CLI unavailable')
  const home = adapter.getCodexHome()
  const child = spawn(binary, ['app-server'], {
    cwd: home,
    env: { ...process.env, CODEX_HOME: home },
    stdio: ['pipe', 'pipe', 'ignore'],
    windowsHide: true,
  })
  const lines = createInterface({ input: child.stdout })
  const closed = new Promise<void>((resolve) => child.once('close', () => resolve()))
  const send = (message: object) => child.stdin.write(JSON.stringify(message) + '\n')
  const timeout = setTimeout(() => child.kill('SIGKILL'), 8000)
  try {
    return await new Promise<T>((resolve, reject) => {
      child.on('error', reject)
      child.stdin.on('error', reject)
      lines.on('error', reject)
      lines.on('close', () => reject(new Error('Codex closed the connection')))
      lines.on('line', (line) => {
        try {
          const response = JSON.parse(line)
          if (response.method) return // Ignore notifications and server-initiated requests.
          if (response.error) return reject(new Error('Codex request failed'))
          if (response.id === 1) {
            send({ method: 'initialized' })
            send({ id: 2, method, params })
          } else if (response.id === 2) {
            resolve(response.result)
          }
        } catch (error) {
          reject(error)
        }
      })
      send({
        id: 1,
        method: 'initialize',
        params: {
          clientInfo: { name: 'toktaken', version: CLI_VERSION },
          capabilities: { experimentalApi: true },
        },
      })
    })
  } finally {
    lines.close()
    child.stdin.end()
    child.kill()
    // Windows keeps a lock on CODEX_HOME until the app-server process exits.
    await closed
    clearTimeout(timeout)
  }
}
