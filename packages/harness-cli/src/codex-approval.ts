import { readFile, realpath } from 'node:fs/promises'
import { isDeepStrictEqual } from 'node:util'
import {
  CODEX_HOOK_EVENTS,
  type CodexHarnessAdapter,
  type CodexHookEvent,
} from '@toktaken/harness-codex'
import { codexRequest } from './codex-app-server.js'
import type { PromptAdapter } from './prompts.js'
import { CLI_VERSION, type CliUi } from './ui.js'

interface HookMetadata {
  key: string
  eventName: string
  handlerType: string
  command?: string
  source: string
  sourcePath: string
  matcher: string | null
  timeoutSec: number
  async: boolean
  isManaged: boolean
  enabled: boolean
  currentHash: string
  trustStatus: string
}

const labels = { trusted: '已批准', untrusted: '待批准', modified: '已变更', disabled: '已禁用' }

interface HookReview {
  event: CodexHookEvent
  command: string
  key: string
  hash: string
  status: keyof typeof labels
}

/** Only accept the same user hooks that the adapter installs, never a filename substring. */
export async function readCodexHooks(adapter: CodexHarnessAdapter): Promise<HookReview[] | null> {
  try {
    const result = await codexRequest<{ data: { hooks: HookMetadata[] }[] }>(
      adapter,
      'hooks/list',
      { cwds: [adapter.getCodexHome()] }
    )
    const hooks = result.data[0]?.hooks
    if (!Array.isArray(hooks)) return null
    const source = await realpath(adapter.getHooksConfigPath())
    const reviews: HookReview[] = []
    for (const { event, command, timeoutSeconds } of adapter.getHookEntries(process.execPath)) {
      const eventName = event.charAt(0).toLowerCase() + event.slice(1)
      const matches = hooks.filter(
        (hook) =>
          hook.source === 'user' &&
          hook.sourcePath === source &&
          hook.isManaged === false &&
          hook.eventName === eventName &&
          hook.handlerType === 'command' &&
          hook.command === command &&
          hook.timeoutSec === timeoutSeconds &&
          hook.matcher === null &&
          hook.async === false
      )
      const hook = matches[0]
      if (matches.length !== 1 || !hook) return null
      const { key, currentHash: hash, enabled, trustStatus } = hook
      if (
        !key.startsWith(source + ':') ||
        typeof hash !== 'string' ||
        !hash ||
        typeof enabled !== 'boolean'
      ) {
        return null
      }
      if (trustStatus !== 'trusted' && trustStatus !== 'untrusted' && trustStatus !== 'modified') {
        return null
      }
      reviews.push({ event, command, key, hash, status: enabled ? trustStatus : 'disabled' })
    }
    return reviews
  } catch {
    // Missing CLI, unsupported protocol or an unreadable configuration.
    return null
  }
}

const manualReview =
  '请在本机 Codex 的 /hooks 或桌面端「设置 → Hooks」中核对、启用并批准 TokTaken 命令。'
const unavailable = `无法核实 Codex 钩子（${CODEX_HOOK_EVENTS.join('、')}）。${manualReview}`

export function codexReviewHint(hooks: HookReview[] | null): string | undefined {
  if (!hooks) return unavailable
  const issues = hooks.filter((hook) => hook.status !== 'trusted')
  if (!issues.length) return
  const details = issues.map((hook) => `${hook.event} ${labels[hook.status]}`).join('、')
  return `${details}。历史同步不依赖钩子。${manualReview}`
}

async function approveReviewedHooks(
  adapter: CodexHarnessAdapter,
  reviewed: HookReview[],
  pending: HookReview[],
  runner: string
): Promise<string | undefined> {
  try {
    // Do not approve a replacement command, a reordered entry or a changed runner.
    const current = await readCodexHooks(adapter)
    if (
      !isDeepStrictEqual(current, reviewed) ||
      (await readFile(adapter.getRunnerPath(), 'utf8')) !== runner
    ) {
      return `审核期间钩子已变化，本次未批准。${manualReview}`
    }
    const value = Object.fromEntries(pending.map(({ key, hash }) => [key, { trusted_hash: hash }]))
    // Use literal hook keys, including dots in paths. Leave disabled and unrelated entries alone.
    await codexRequest(adapter, 'config/batchWrite', {
      edits: [{ keyPath: 'hooks.state', mergeStrategy: 'upsert', value }],
    })
    const verified = await readCodexHooks(adapter)
    if (
      !verified ||
      verified.some(
        ({ key, hash }, index) => key !== reviewed[index]?.key || hash !== reviewed[index]?.hash
      )
    ) {
      return unavailable
    }
    return codexReviewHint(verified)
  } catch {
    return `无法确认批准结果。${manualReview}`
  }
}

export async function reviewCodexHooks(
  adapter: CodexHarnessAdapter,
  cliEntryPath: string,
  prompts: PromptAdapter,
  writeOut: (chunk: string) => void,
  ui: CliUi
): Promise<void> {
  const hooks = await readCodexHooks(adapter)
  const runner = adapter.buildRunner({
    nodePath: process.execPath,
    cliEntryPath,
    pluginVersion: CLI_VERSION,
  })
  const warn = (message: string) => writeOut(`${ui.statusLine('warn', message, 2)}\n`)
  if (!hooks || (await readFile(adapter.getRunnerPath(), 'utf8').catch(() => null)) !== runner) {
    return warn(unavailable)
  }

  let hint = codexReviewHint(hooks)
  const pending = hooks.filter((hook) => hook.status === 'untrusted' || hook.status === 'modified')
  if (pending.length && prompts.isInteractive) {
    writeOut(`${ui.section('批准 Codex 自动上报')}\n`)
    writeOut(`${ui.railLine('  批准后，Codex 将在本机运行以下命令，向已配置的服务器上报用量。')}\n`)
    for (const hook of hooks) {
      writeOut(`${ui.railLine(`  [${labels[hook.status]}] ${hook.event}`)}\n`)
      writeOut(`${ui.railLine(`    ${hook.command}`, 4)}\n`)
    }
    const consent = await prompts.confirm({
      message: `是否在本机批准这 ${pending.length} 条待审核的 TokTaken 命令？`,
      defaultValue: false,
    })
    if (consent) hint = await approveReviewedHooks(adapter, hooks, pending, runner)
  }
  if (hint) return warn(hint)
  writeOut(
    `${ui.statusLine('success', '本机 Codex 自动上报命令已批准。请重启 Codex 并新建会话验证上报。', 2)}\n`
  )
}
