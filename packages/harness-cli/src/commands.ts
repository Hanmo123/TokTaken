import { existsSync } from 'node:fs'
import { readFile } from 'node:fs/promises'
import {
  createReporterLogger,
  DiskSpoolStore,
  inspectDeadLetters,
  loadReporterConfig,
  maskDeviceKey,
  RelayClient,
  repairDeadLetters,
  TelemetryReporter,
  TokTakenIngestClient,
  type DeadLetterReport,
  type FlushSummary,
  type HarnessRegistry,
  type RelayPingResponse,
  type ReporterPaths,
  type ResolvedReporterConfig,
} from '@toktaken/harness-core'
import { runtimePath, runtimeWorks } from './runtime.js'
import { formatFlushSummary } from './sync-runner.js'
import {
  collectHarnessStatuses,
  formatPluginVersionTransition,
  getOutdatedHarnessStatuses,
  renderOutdatedPluginsCallout,
} from './plugin-updates.js'
import { CLI_VERSION, type CliUi, type KeyValueRow } from './ui.js'

export function formatRelayStatusBadge(ping: RelayPingResponse | null): string {
  if (!ping) {
    return 'stopped (on-demand)'
  }
  const enabledUpstreams = ping.upstreams.filter((u) => u.enabled).length
  return `running (pid=${ping.pid}, upstreams=${enabledUpstreams})`
}

export function renderHarnessList(
  registry: HarnessRegistry,
  writeOut: (s: string) => void,
  ui: CliUi,
  embedded = false
): void {
  const adapters = registry.list()
  const title = `Registered harnesses (${adapters.length})`
  writeOut(`${embedded ? ui.section(title) : `\n${ui.banner(title)}\n${ui.railLine()}`}\n`)
  for (const [idx, adapter] of adapters.entries()) {
    if (idx > 0 && embedded) {
      writeOut(`${ui.railLine()}\n`)
    }
    const aliasText =
      adapter.aliases && adapter.aliases.length > 0
        ? ` ${ui.dim(`[aliases: ${adapter.aliases.join(', ')}]`)}`
        : ''
    writeOut(
      `${ui.railLine(`${ui.cyan('•')} ${ui.bold(adapter.id.padEnd(18))} ${adapter.displayName}${aliasText} ${ui.dim(`— ${adapter.description}`)}`, 20)}\n`
    )
  }
  if (!embedded) {
    writeOut(`${ui.railLine()}\n${ui.footer()}\n`)
  }
}

export async function renderConfigShow(
  paths: ReporterPaths,
  env: NodeJS.ProcessEnv,
  writeOut: (s: string) => void,
  ui: CliUi,
  embedded = false
): Promise<ResolvedReporterConfig> {
  const config = await loadReporterConfig({ paths, env })
  const title = '当前连接与全局配置'
  writeOut(`${embedded ? ui.section(title) : `\n${ui.banner(title)}\n${ui.railLine()}`}\n`)
  writeOut(
    `${ui.kvRows([
      { key: 'Config file', value: paths.configFile },
      { key: 'API URL', value: `${config.apiUrl} ${ui.dim(`(${config.sources.apiUrl})`)}` },
      {
        key: 'Device Key',
        value: `${maskDeviceKey(config.deviceKey)} ${ui.dim(`(${config.sources.deviceKey})`)}`,
      },
      { key: 'Disabled', value: String(config.disabled), spacerBefore: true },
      { key: 'Debug', value: String(config.debug) },
      { key: 'Timeout', value: `${config.timeoutMs}ms` },
    ])}\n`
  )

  if (config.upstreams.length > 1) {
    writeOut(
      `${ui.railLine()}\n${ui.section(`Upstreams (${config.upstreams.length} configured, source=${config.sources.upstreams})`)}\n`
    )
    for (const upstream of config.upstreams) {
      const stateLabel = `${upstream.enabled ? 'enabled' : 'disabled'}${upstream.primary ? ', primary' : ''}`
      const badge = ui.badge(stateLabel, upstream.enabled ? 'success' : 'muted')
      writeOut(
        `${ui.railLine(`${ui.cyan('•')} ${ui.bold(upstream.name.padEnd(14))} ${badge} ${upstream.apiUrl}  ${ui.dim(`key=${maskDeviceKey(upstream.deviceKey)}`)}`, 16)}\n`
      )
    }
  }
  if (!embedded) {
    writeOut(`${ui.railLine()}\n${ui.footer()}\n`)
  }

  return config
}

export async function renderUpstreamList(options: {
  paths: ReporterPaths
  env: NodeJS.ProcessEnv
  writeOut: (s: string) => void
  ui: CliUi
  asJson?: boolean
  embedded?: boolean
}): Promise<ResolvedReporterConfig> {
  const { paths, env, writeOut, ui, asJson, embedded } = options
  const config = await loadReporterConfig({ paths, env })

  if (asJson) {
    writeOut(
      `${JSON.stringify(
        {
          source: config.sources.upstreams,
          upstreams: config.upstreams.map((u) => ({
            name: u.name,
            apiUrl: u.apiUrl,
            deviceKey: maskDeviceKey(u.deviceKey),
            hasDeviceKey: Boolean(u.deviceKey),
            enabled: u.enabled,
            primary: Boolean(u.primary),
            timeoutMs: u.timeoutMs,
            source: u.source,
          })),
        },
        null,
        2
      )}\n`
    )
    return config
  }

  const title = `Configured upstreams (${config.upstreams.length}, source=${config.sources.upstreams})`
  writeOut(`${embedded ? ui.section(title) : `\n${ui.banner(title)}\n${ui.railLine()}`}\n`)
  for (const [idx, upstream] of config.upstreams.entries()) {
    if (idx > 0 && embedded) {
      writeOut(`${ui.railLine()}\n`)
    }
    const label = `${upstream.enabled ? 'enabled' : 'disabled'}${upstream.primary ? ', primary' : ''}`
    const badge = ui.badge(label, upstream.enabled ? 'success' : 'muted')
    const dot = upstream.enabled ? ui.green('●') : ui.dim('○')
    writeOut(
      `${ui.railLine(`${dot} ${ui.bold(upstream.name.padEnd(14))} ${badge} ${upstream.apiUrl}  ${ui.dim(`key=${maskDeviceKey(upstream.deviceKey)}  timeout=${upstream.timeoutMs}ms`)}`, 16)}\n`
    )
  }
  if (!embedded) {
    writeOut(`${ui.railLine()}\n${ui.footer()}\n`)
  }

  return config
}

export async function renderStatusReport(options: {
  registry: HarnessRegistry
  paths: ReporterPaths
  env: NodeJS.ProcessEnv
  writeOut: (s: string) => void
  ui: CliUi
  asJson?: boolean
  embedded?: boolean
  fetchImpl?: typeof fetch
}): Promise<{
  config: ResolvedReporterConfig
  pendingSpool: number
  relayPing: RelayPingResponse | null
}> {
  const { registry, paths, env, writeOut, ui, asJson, embedded, fetchImpl } = options
  const config = await loadReporterConfig({ paths, env })
  const spool = new DiskSpoolStore({
    spoolDir: paths.spoolDir,
    deadLetterDir: paths.deadLetterDir,
  })

  const upstreamNames = config.upstreams.map((u) => u.name)
  const relayClient = new RelayClient({ socketPath: paths.relaySocketPath })

  const [upstreamHealths, pendingSpool, pendingByUpstream, harnesses, relayPing] =
    await Promise.all([
      Promise.all(
        config.upstreams.map(async (upstream) => {
          const client = new TokTakenIngestClient({
            apiUrl: upstream.apiUrl,
            deviceKey: upstream.deviceKey,
            timeoutMs: Math.min(upstream.timeoutMs, 3_000),
            ...(fetchImpl ? { fetchImpl } : {}),
          })
          const health = await client.checkHealth()
          return { upstream, health }
        })
      ),
      spool.count(),
      spool.countPendingByUpstream(upstreamNames),
      collectHarnessStatuses(registry),
      relayClient.ping(),
    ])

  const primaryEntry =
    upstreamHealths.find((item) => item.upstream.primary) ?? upstreamHealths[0]
  const health = primaryEntry?.health ?? { ok: false, error: 'No upstream configured' }
  const outdatedHarnesses = getOutdatedHarnessStatuses(harnesses)

  if (asJson) {
    writeOut(
      `${JSON.stringify(
        {
          cliVersion: CLI_VERSION,
          config: {
            apiUrl: config.apiUrl,
            deviceKey: maskDeviceKey(config.deviceKey),
            hasDeviceKey: Boolean(config.deviceKey),
            disabled: config.disabled,
            sources: config.sources,
          },
          health,
          relay: relayPing
            ? {
                running: true,
                pid: relayPing.pid,
                startedAt: relayPing.startedAt,
                socketPath: paths.relaySocketPath,
                upstreams: relayPing.upstreams,
                pendingRealtimeCount: relayPing.pendingRealtimeCount,
              }
            : {
                running: false,
                socketPath: paths.relaySocketPath,
              },
          upstreams: upstreamHealths.map(({ upstream, health: h }) => ({
            name: upstream.name,
            apiUrl: upstream.apiUrl,
            deviceKey: maskDeviceKey(upstream.deviceKey),
            hasDeviceKey: Boolean(upstream.deviceKey),
            enabled: upstream.enabled,
            primary: Boolean(upstream.primary),
            source: upstream.source,
            timeoutMs: upstream.timeoutMs,
            health: h,
            pendingSpool: pendingByUpstream[upstream.name] ?? 0,
          })),
          spool: {
            pending: pendingSpool,
            byUpstream: pendingByUpstream,
          },
          harnesses,
          outdatedHarnesses: outdatedHarnesses.map((item) => ({
            harness: item.harness,
            installedPluginVersion: item.installedPluginVersion ?? null,
            bundledPluginVersion: item.bundledPluginVersion ?? CLI_VERSION,
          })),
        },
        null,
        2
      )}\n`
    )
    return { config, pendingSpool, relayPing }
  }

  const relaySummaryText = formatRelayStatusBadge(relayPing)
  if (embedded) {
    writeOut(`${ui.section('连接与队列概览')}\n`)
  } else {
    writeOut(
      `\n${ui.banner(`TokTaken Harness Reporter v${CLI_VERSION} · 运行状态`)}\n${ui.railLine()}\n${ui.section('连接与队列概览')}\n`
    )
  }

  if (upstreamHealths.length <= 1) {
    const healthText = health.ok
      ? ui.green('reachable')
      : ui.red(`unreachable: ${health.error ?? 'error'}`)
    writeOut(
      `${ui.kvRows([
        { key: 'API URL', value: `${config.apiUrl} (${healthText})` },
        {
          key: 'DeviceKey',
          value: `${maskDeviceKey(config.deviceKey)} ${ui.dim(`(${config.sources.deviceKey})`)}`,
        },
        {
          key: 'Reporting',
          value: config.disabled ? ui.yellow('paused (disabled=true)') : ui.green('active'),
        },
        { key: 'Spool', value: `${pendingSpool} pending turn(s)` },
        { key: 'Relay', value: relaySummaryText },
      ])}\n`
    )
  } else {
    const enabledCount = config.upstreams.filter((u) => u.enabled).length
    writeOut(
      `${ui.kvRows([
        {
          key: 'Reporting',
          value: config.disabled ? ui.yellow('paused (disabled=true)') : ui.green('active'),
        },
        { key: 'Spool', value: `${pendingSpool} pending turn(s)` },
        { key: 'Relay', value: relaySummaryText },
      ])}\n`
    )
    writeOut(
      `${ui.railLine()}\n${ui.section(`Upstreams (${enabledCount}/${config.upstreams.length} enabled)`)}\n`
    )
    for (const { upstream, health: h } of upstreamHealths) {
      const stateBadge = ui.badge(
        upstream.enabled ? 'enabled' : 'disabled',
        upstream.enabled ? 'success' : 'muted'
      )
      const healthBadge = h.ok
        ? ui.green('reachable')
        : ui.red(`unreachable: ${h.error ?? 'error'}`)
      const pending = pendingByUpstream[upstream.name] ?? 0
      writeOut(
        `${ui.railLine(`${upstream.enabled ? ui.green('●') : ui.dim('○')} ${ui.bold(upstream.name.padEnd(14))} ${stateBadge} ${upstream.apiUrl} (${healthBadge}) ${ui.dim(`· key=${maskDeviceKey(upstream.deviceKey)} · pending=${pending}`)}`, 17)}\n`
      )
    }
  }

  writeOut(`${ui.railLine()}\n${ui.section('Harnesses')}\n`)
  for (const item of harnesses) {
    const isOutdated = item.installed && Boolean(item.pluginUpdateAvailable)
    const badge = isOutdated
      ? ui.badge(`update available: ${formatPluginVersionTransition(item, 'en')}`, 'warn')
      : item.installed
        ? ui.badge(
            item.installedPluginVersion ? `installed v${item.installedPluginVersion}` : 'installed',
            'success'
          )
        : item.detected
          ? ui.badge('detected', 'info')
          : ui.badge('not found', 'muted')
    const dot = isOutdated
      ? ui.yellow('!')
      : item.installed
        ? ui.green('●')
        : item.detected
          ? ui.cyan('•')
          : ui.dim('○')
    writeOut(
      `${ui.railLine(`${dot} ${ui.bold(item.harness.padEnd(18))} ${badge} ${ui.dim(item.details.join(' · '))}`, 21)}\n`
    )
  }
  if (outdatedHarnesses.length > 0) {
    writeOut(`${ui.railLine()}\n${renderOutdatedPluginsCallout(outdatedHarnesses, ui)}`)
  }
  if (!embedded) {
    writeOut(`${ui.footer()}\n`)
  }

  return { config, pendingSpool, relayPing }
}

export async function renderDoctorReport(options: {
  registry: HarnessRegistry
  paths: ReporterPaths
  env: NodeJS.ProcessEnv
  writeOut: (s: string) => void
  ui: CliUi
  embedded?: boolean
  fetchImpl?: typeof fetch
}): Promise<void> {
  const { registry, paths, env, writeOut, ui, embedded, fetchImpl } = options
  const config = await loadReporterConfig({ paths, env })
  const spool = new DiskSpoolStore({
    spoolDir: paths.spoolDir,
    deadLetterDir: paths.deadLetterDir,
  })
  const upstreamNames = config.upstreams.map((u) => u.name)
  const relayClient = new RelayClient({ socketPath: paths.relaySocketPath })

  const [upstreamHealths, pendingSpool, pendingByUpstream, deadLetters, statuses, relayPing] =
    await Promise.all([
      Promise.all(
        config.upstreams.map(async (upstream) => {
          const client = new TokTakenIngestClient({
            apiUrl: upstream.apiUrl,
            deviceKey: upstream.deviceKey,
            timeoutMs: Math.min(upstream.timeoutMs, 3_000),
            ...(fetchImpl ? { fetchImpl } : {}),
          })
          return { upstream, health: await client.checkHealth() }
        })
      ),
      spool.count(),
      spool.countPendingByUpstream(upstreamNames),
      inspectDeadLetters({ paths, upstreams: config.upstreams }),
      collectHarnessStatuses(registry),
      relayClient.ping(),
    ])

  const primary = upstreamHealths.find((item) => item.upstream.primary) ?? upstreamHealths[0]
  const primaryHealth = primary?.health ?? { ok: false, error: 'unreachable' }

  if (embedded) {
    writeOut(`${ui.section('核心配置与连通性')}\n`)
  } else {
    writeOut(
      `\n${ui.banner(`TokTaken Reporter Doctor v${CLI_VERSION} · 本机健康诊断`)}\n${ui.railLine()}\n${ui.section('核心配置与连通性')}\n`
    )
  }

  const rows: KeyValueRow[] = [
    {
      key: 'Config file',
      value: `${paths.configFile}${existsSync(paths.configFile) ? '' : ui.dim(' (not created yet)')}`,
    },
    { key: 'State dir', value: paths.stateDir },
  ]

  if (upstreamHealths.length <= 1) {
    rows.push({
      key: 'API endpoint',
      value: `${config.apiUrl} -> ${
        primaryHealth.ok
          ? ui.green(
              `OK (${primaryHealth.service ?? 'api'}, driver=${primaryHealth.telemetryDriver ?? 'unknown'})`
            )
          : ui.red(`FAIL (${primaryHealth.error ?? 'unreachable'})`)
      }`,
    })
    rows.push({
      key: 'Device key',
      value: config.deviceKey
        ? `${maskDeviceKey(config.deviceKey)} ${ui.dim(`(${config.sources.deviceKey})`)}`
        : ui.yellow(
            'MISSING — run `toktaken setup` or `toktaken config set --device-key <key>`'
          ),
    })
  } else {
    rows.push({
      key: 'Upstreams',
      value: `${upstreamHealths.length} configured (${config.sources.upstreams})`,
    })
  }

  rows.push({
    key: 'Spool queue',
    value: `${pendingSpool} pending, ${deadLetters.totalFiles} dead-letter`,
    spacerBefore: true,
  })
  rows.push({
    key: 'Relay',
    value: `${formatRelayStatusBadge(relayPing)} ${ui.dim(`(${paths.relaySocketPath})`)}`,
  })

  writeOut(`${ui.kvRows(rows, { minKeyWidth: 13 })}\n`)

  if (upstreamHealths.length > 1) {
    for (const { upstream, health } of upstreamHealths) {
      const stateBadge = ui.badge(
        upstream.enabled ? 'ON' : 'OFF',
        upstream.enabled ? 'success' : 'muted'
      )
      const healthText = health.ok
        ? ui.green(`OK (${health.service ?? 'api'}, driver=${health.telemetryDriver ?? 'unknown'})`)
        : ui.red(`FAIL (${health.error ?? 'unreachable'})`)
      const keyText = upstream.deviceKey ? maskDeviceKey(upstream.deviceKey) : ui.yellow('MISSING')
      const pending = pendingByUpstream[upstream.name] ?? 0
      writeOut(
        `${ui.railLine(`  ${stateBadge} ${ui.bold(upstream.name.padEnd(12))} ${upstream.apiUrl} · ${healthText} · key=${keyText} · pending=${pending}`)}\n`
      )
    }
  }

  writeOut(`${ui.railLine()}\n${ui.section('Dead-letter diagnostics')}\n`)
  renderDeadLetters(deadLetters, writeOut, ui)
  if (deadLetters.repairable) {
    writeOut(`${ui.railLine('Run `toktaken doctor --repair` to re-queue repairable records.')}\n`)
  }

  const outdatedStatuses = getOutdatedHarnessStatuses(statuses)
  writeOut(`${ui.railLine()}\n${ui.section('Harnesses')}\n`)
  const runtimeHealth = new Map<string, boolean>()
  for (const [idx, status] of statuses.entries()) {
    if (idx > 0) {
      writeOut(`${ui.railLine()}\n`)
    }
    const isOutdated = status.installed && Boolean(status.pluginUpdateAvailable)
    const version = status.installedPluginVersion ?? CLI_VERSION
    if (status.hookRuntime === 'managed' && !runtimeHealth.has(version)) {
      runtimeHealth.set(version, await runtimeWorks(runtimePath(paths.stateDir, version), version))
    }
    const broken = status.hookRuntime === 'managed' && !runtimeHealth.get(version)
    const needsRepair = broken || status.hookRuntime === 'npx-cache'
    const badge = needsRepair
      ? ui.badge('REPAIR', 'warn')
      : isOutdated
        ? ui.badge('OUTDATED', 'warn')
        : status.installed
          ? ui.badge('OK', 'success')
          : status.detected
            ? ui.badge('UNINSTALLED', 'warn')
            : ui.badge('ABSENT', 'muted')
    writeOut(`${ui.railLine(`${badge} ${ui.bold(status.harness)} ${ui.dim(`(${status.displayName})`)}`)}\n`)
    if (isOutdated) {
      writeOut(
        `${ui.railLine(`    ${ui.yellow('⚠')} ${ui.yellow(`plugin version mismatch (${formatPluginVersionTransition(status, 'en')}) — run \`toktaken update\``)}`, 6)}\n`
      )
    }
    if (status.hookRuntime) {
      const reason = status.hookRuntime === 'npx-cache'
        ? 'Hooks depend on temporary npx cache'
        : broken ? 'Managed CLI failed startup check' : `Managed CLI v${version} startup OK`
      const fix = needsRepair ? ` — run toktaken update ${status.harness}` : ''
      writeOut(`${ui.railLine(`    ${reason}${fix}`, 6)}\n`)
    }
    for (const detail of status.details) {
      writeOut(`${ui.railLine(`    ${ui.dim('·')} ${ui.dim(detail)}`)}\n`)
    }
  }
  if (outdatedStatuses.length > 0) {
    writeOut(`${ui.railLine()}\n${renderOutdatedPluginsCallout(outdatedStatuses, ui)}`)
  }

  if (existsSync(paths.logFile)) {
    const logContent = await readFile(paths.logFile, 'utf8').catch(() => '')
    const tail = logContent.trim().split('\n').filter(Boolean).slice(-5)
    if (tail.length > 0) {
      writeOut(`${ui.railLine()}\n${ui.section('Recent logs')}\n`)
      for (const line of tail) {
        writeOut(`${ui.railLine(ui.dim(line))}\n`)
      }
    }
  }
  if (!embedded) {
    writeOut(`${ui.footer()}\n`)
  }
}

function renderDeadLetters(
  report: DeadLetterReport,
  writeOut: (s: string) => void,
  ui: CliUi
): void {
  const line = (text: string) => writeOut(`${ui.railLine(text)}\n`)
  line(`${report.totalFiles} files · ${report.repairable} repairable · ${report.unrepairable} unrepairable`)
  const counts = new Map<string, number>()
  for (const item of report.items) {
    for (const category of item.categories) counts.set(category, (counts.get(category) ?? 0) + 1)
  }
  if (counts.size) line([...counts].map(([name, count]) => `${name}=${count}`).join(' · '))

  // Filenames and recorded server errors may contain terminal control characters.
  const plain = (value: string) => value.replace(/[\p{Cc}\p{Cf}]/gu, ' ')
  for (const item of report.items) {
    const target = item.targets.join(', ') || 'unknown'
    line(`${item.status.toUpperCase()} ${plain(item.file)} · target=${plain(target)}`)
    if (item.categories.length) line('  ' + item.categories.join(', '))
    if (item.failureReason) line(`  ${plain(item.failureReason.slice(0, 500))}`)
    if (item.explanation) line(`  ${plain(item.explanation)}`)
  }
}

/** Offline recovery has no health checks, relay interactions, or delivery side effects. */
export async function executeDeadLetterRepair(options: {
  paths: ReporterPaths
  env: NodeJS.ProcessEnv
  writeOut: (s: string) => void
  ui: CliUi
  upstream?: string
}): Promise<number> {
  const { paths, env, writeOut, ui, upstream } = options
  const { upstreams } = await loadReporterConfig({ paths, env })
  const report = await repairDeadLetters({ paths, upstreams, ...(upstream ? { upstream } : {}) })
  writeOut(`\n${ui.banner('Dead-letter repair')}\n${ui.railLine()}\n`)
  if (upstream) writeOut(`${ui.railLine(`Selected upstream ${upstream}`)}\n`)
  renderDeadLetters(report, writeOut, ui)
  const summary = `${report.repaired} repaired · ${report.skipped} skipped · ${report.unrepairable} unrepairable · ${report.failed} failed`
  writeOut(`${ui.railLine()}\n${ui.railLine(summary)}\n`)
  if (report.repaired) {
    writeOut(`${ui.railLine('Run `toktaken flush` to deliver the recovered backlog.')}\n`)
  }
  writeOut(`${ui.footer()}\n`)
  return report.failed ? 1 : 0
}

export async function executeSpoolFlush(options: {
  paths: ReporterPaths
  env: NodeJS.ProcessEnv
  writeOut: (s: string) => void
  ui: CliUi
  quiet?: boolean
  upstream?: string
  maxItems?: number
  fetchImpl?: typeof fetch
}): Promise<FlushSummary> {
  const { paths, env, writeOut, ui, quiet, upstream, maxItems, fetchImpl } = options
  const config = await loadReporterConfig({ paths, env })
  const logger = createReporterLogger({ logFile: paths.logFile, debug: config.debug })
  const spool = new DiskSpoolStore({
    spoolDir: paths.spoolDir,
    deadLetterDir: paths.deadLetterDir,
  })
  const reporter = new TelemetryReporter({
    config,
    spool,
    logger,
    ...(fetchImpl ? { fetchImpl } : {}),
  })
  const relayClient = new RelayClient({
    socketPath: paths.relaySocketPath,
    logger,
  })
  const flushResult = await relayClient.requestFlush({
    wait: true,
    ...(maxItems ? { maxItems } : {}),
    ...(upstream ? { upstream } : {}),
    fallback: { reporter },
  })
  const summary =
    flushResult.summary ??
    (await reporter.flush({
      ...(maxItems ? { maxItems } : {}),
      ...(upstream ? { upstream } : {}),
    }))

  if (!quiet) {
    writeOut(formatFlushSummary('Flushed spool', summary, ui))
  }
  return summary
}

export async function renderRelayStatus(options: {
  paths: ReporterPaths
  writeOut: (s: string) => void
  ui: CliUi
  asJson?: boolean
  embedded?: boolean
}): Promise<RelayPingResponse | null> {
  const { paths, writeOut, ui, asJson, embedded } = options
  const client = new RelayClient({ socketPath: paths.relaySocketPath })
  const ping = await client.ping()

  if (asJson) {
    writeOut(
      `${JSON.stringify(
        ping
          ? {
              running: true,
              pid: ping.pid,
              startedAt: ping.startedAt,
              socketPath: paths.relaySocketPath,
              upstreams: ping.upstreams,
              pendingRealtimeCount: ping.pendingRealtimeCount,
            }
          : {
              running: false,
              socketPath: paths.relaySocketPath,
            },
        null,
        2
      )}\n`
    )
    return ping
  }

  const title = '本机多路复用实时中继 (Relay)'
  writeOut(`${embedded ? ui.section(title) : `\n${ui.banner(title)}\n${ui.railLine()}`}\n`)
  const rows: KeyValueRow[] = [
    { key: 'Relay', value: formatRelayStatusBadge(ping) },
    { key: 'Socket', value: paths.relaySocketPath },
  ]
  if (ping) {
    rows.push({ key: 'Started', value: ping.startedAt })
    rows.push({ key: 'Queued RT', value: `${ping.pendingRealtimeCount} request(s)` })
  }
  writeOut(`${ui.kvRows(rows, { minKeyWidth: 9 })}\n`)
  if (!embedded) {
    writeOut(`${ui.footer()}\n`)
  }
  return ping
}

export async function stopRelayService(options: {
  paths: ReporterPaths
  writeOut: (s: string) => void
  ui: CliUi
  quiet?: boolean
  asJson?: boolean
}): Promise<boolean> {
  const { paths, writeOut, ui, quiet, asJson } = options
  const client = new RelayClient({ socketPath: paths.relaySocketPath })
  const stopped = await client.stop()

  if (asJson) {
    writeOut(`${JSON.stringify({ stopped, socketPath: paths.relaySocketPath }, null, 2)}\n`)
    return stopped
  }

  if (!quiet) {
    writeOut(
      stopped
        ? `${ui.statusLine('success', `Stopped relay (${paths.relaySocketPath})`)}\n`
        : `${ui.statusLine('info', 'Relay is not running')}\n`
    )
  }
  return stopped
}

/** Stops an existing relay after a plugin change leaves no installed plugins. */
export async function stopRelayIfNoPluginsInstalled(options: {
  registry: HarnessRegistry
  paths: ReporterPaths
  targetDir?: string
}): Promise<boolean> {
  const statuses = await Promise.all(
    options.registry.listPlugins().map((adapter) =>
      adapter.getStatus(options.targetDir ? { targetDir: options.targetDir } : undefined)
    )
  )
  if (statuses.some((status) => status.installed)) return false
  return new RelayClient({ socketPath: options.paths.relaySocketPath }).stop()
}
