import assert from 'node:assert/strict'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import http from 'node:http'
import { createRequire } from 'node:module'
import os from 'node:os'
import path from 'node:path'
import { describe, it } from 'node:test'
import zlib from 'node:zlib'
import {
  DiskSpoolStore,
  FileCursorStore,
  FileScanState,
  RelayClient,
  RelayServer,
  createReporterLogger,
  loadReporterConfig,
  resolveReporterPaths,
  writeStoredConfig,
} from '@toktaken/harness-core'
import type { TelemetryRealtimeIngestInput, TelemetryTurnIngestInput } from '@toktaken/shared'
import {
  OpenClawTelemetryCollector,
  createOpenClawAdapter,
  createOpenClawHookBridge,
  discoverOpenClawDataSources,
  extractTurnsFromOpenClawSession,
  readOpenClawSqliteSessions,
} from '../src/index.js'

const require = createRequire(import.meta.url)

interface DatabaseSyncCtor {
  new (location: string): {
    exec(sql: string): void
    prepare(sql: string): { run(...params: unknown[]): void }
    close(): void
  }
}

function getDatabaseSync(): DatabaseSyncCtor | null {
  try {
    return (require('node:sqlite') as { DatabaseSync: DatabaseSyncCtor }).DatabaseSync
  } catch {
    return null
  }
}

function seedOpenClawSqlite(dbPath: string, options: { useZstd?: boolean } = {}): void {
  const DatabaseSync = getDatabaseSync()
  if (!DatabaseSync) throw new Error('node:sqlite unavailable in test runtime')
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(`
      PRAGMA journal_mode = WAL;
      CREATE TABLE session_windows (
        session_id TEXT PRIMARY KEY,
        session_key TEXT,
        agent_harness_id TEXT,
        parent_session_key TEXT,
        spawned_by TEXT,
        model_provider TEXT,
        model TEXT,
        status TEXT,
        started_at INTEGER,
        ended_at INTEGER,
        created_at INTEGER,
        updated_at INTEGER
      );
      CREATE TABLE transcript_events (
        session_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        event_json TEXT,
        event_zstd BLOB,
        created_at INTEGER
      );
    `)

    const t0 = Date.parse('2026-12-27T09:00:00.000Z')
    const insertWin = db.prepare(
      'INSERT INTO session_windows VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
    )
    const insertEv = db.prepare('INSERT INTO transcript_events VALUES (?, ?, ?, ?, ?)')

    const putEvent = (sessionId: string, seq: number, event: Record<string, unknown>, createdAt: number) => {
      const json = JSON.stringify(event)
      if (options.useZstd && typeof zlib.zstdCompressSync === 'function') {
        insertEv.run(sessionId, seq, null, zlib.zstdCompressSync(Buffer.from(json, 'utf8')), createdAt)
      } else {
        insertEv.run(sessionId, seq, json, null, createdAt)
      }
    }

    // 1. Normal persistent session with a rewound/abandoned branch and human-wait tool
    insertWin.run(
      'sess-sql-1',
      'agent:main:main',
      'openclaw',
      null,
      null,
      'anthropic',
      'claude-sonnet-4-6',
      'completed',
      t0,
      t0 + 70_000,
      t0,
      t0 + 70_000
    )

    putEvent('sess-sql-1', 1, { type: 'session', id: 'sess-sql-1', cwd: '/Users/dev/toktaken', timestamp: t0 }, t0)
    putEvent(
      'sess-sql-1',
      2,
      { type: 'message', id: 'u1', parentId: null, timestamp: t0, message: { role: 'user', content: 'SECRET_SQL_PROMPT' } },
      t0
    )
    // Abandoned branch (should NOT be counted once active branch diverges from u1 -> a1_active!)
    putEvent(
      'sess-sql-1',
      3,
      {
        type: 'message',
        id: 'a1_abandoned',
        parentId: 'u1',
        timestamp: t0 + 500,
        message: {
          role: 'assistant',
          provider: 'anthropic',
          model: 'claude-sonnet-4-6',
          stopReason: 'end_turn',
          usage: { input: 99999, output: 99999 },
        },
      },
      t0 + 500
    )
    // Active branch: a1_active -> ask_user (60s human wait) -> a2_final
    putEvent(
      'sess-sql-1',
      4,
      {
        type: 'message',
        id: 'a1_active',
        parentId: 'u1',
        timestamp: t0 + 1000,
        message: {
          role: 'assistant',
          provider: 'anthropic',
          model: 'claude-sonnet-4-6',
          durationMs: 1000,
          stopReason: 'tool_use',
          content: [{ type: 'toolCall', id: 'tc-wait', name: 'ask_user', arguments: { q: 'SECRET_Q' } }],
          usage: { input: 800, output: 200, cacheRead: 100 },
        },
      },
      t0 + 1000
    )
    putEvent(
      'sess-sql-1',
      5,
      {
        type: 'message',
        id: 'tr-wait',
        parentId: 'a1_active',
        timestamp: t0 + 61_000,
        message: {
          role: 'toolResult',
          toolCallId: 'tc-wait',
          toolName: 'ask_user',
          content: 'SECRET_ANSWER',
        },
      },
      t0 + 61_000
    )
    putEvent(
      'sess-sql-1',
      6,
      {
        type: 'message',
        id: 'a2_final',
        parentId: 'tr-wait',
        timestamp: t0 + 62_500,
        message: {
          role: 'assistant',
          provider: 'anthropic',
          model: 'claude-sonnet-4-6',
          durationMs: 1500,
          stopReason: 'end_turn',
          content: [{ type: 'text', text: 'SECRET_SQL_REPLY' }],
          usage: { input: 1200, output: 300 },
        },
      },
      t0 + 62_500
    )

    // 2. Summary-only window with NO transcript_events -> MUST be skipped (never fabricate!)
    insertWin.run(
      'sess-summary-only',
      'agent:main:summary',
      'openclaw',
      null,
      null,
      'openai',
      'gpt-5.4',
      'completed',
      t0,
      t0 + 5000,
      t0,
      t0 + 5000
    )
  } finally {
    db.close()
  }
}

describe('OpenClawHarnessAdapter install, sync, and offline recovery', () => {
  it('installs, reports status, preserves unrelated openclaw.json config, rejects corrupt JSON, and uninstalls idempotently', async (t) => {
    const tmpHome = await mkdtemp(path.join(os.tmpdir(), 'tt-openclaw-install-'))
    t.after(() => rm(tmpHome, { recursive: true, force: true }))

    const adapter = createOpenClawAdapter({ homeDir: tmpHome, binaryName: null })
    const configPath = adapter.getConfigPath()
    const managedCli = path.join(
      tmpHome,
      '.local',
      'state',
      'toktaken',
      'runtime',
      '0.3.2',
      'node_modules',
      '@toktaken',
      'harness-cli',
      'dist',
      'bin.js'
    )

    // 1. Corrupt openclaw.json MUST abort before writing any plugin files
    await mkdir(path.dirname(configPath), { recursive: true })
    await writeFile(configPath, '{ invalid json', 'utf8')
    await assert.rejects(
      () => adapter.install({ nodePath: process.execPath, cliEntryPath: managedCli }),
      /Cannot parse/
    )
    assert.equal((await adapter.getStatus()).installed, false)

    // 2. Valid JSONC user config with unrelated keys + existing plugins.allow is preserved
    await writeFile(
      configPath,
      `{
        // Existing user comment
        "gateway": { "port": 18789 },
        "plugins": {
          "allow": ["existing-plugin"],
          "entries": {
            "existing-plugin": { "enabled": true, "config": { "foo": "bar" } }
          }
        },
      }\n`,
      'utf8'
    )

    const res1 = await adapter.install({
      nodePath: process.execPath,
      cliEntryPath: managedCli,
      pluginVersion: '0.3.2',
    })
    assert.equal(res1.installed, true)

    const status = await adapter.getStatus({ expectedPluginVersion: '0.3.2' })
    assert.equal(status.installed, true)
    assert.equal(status.detected, true)
    assert.equal(status.hookRuntime, 'managed')
    assert.equal(status.installedPluginVersion, '0.3.2')
    assert.equal(status.pluginUpdateAvailable, false)

    const savedConfig = JSON.parse(await readFile(configPath, 'utf8')) as Record<string, unknown>
    assert.deepEqual(savedConfig.gateway, { port: 18789 })
    const plugins = savedConfig.plugins as Record<string, unknown>
    assert.deepEqual(plugins.allow, ['existing-plugin', 'toktaken-telemetry'])
    const entries = plugins.entries as Record<string, Record<string, unknown>>
    assert.deepEqual(entries['existing-plugin'], { enabled: true, config: { foo: 'bar' } })
    assert.deepEqual(entries['toktaken-telemetry'], {
      enabled: true,
      hooks: { allowConversationAccess: true },
    })

    // Idempotent second install
    const res2 = await adapter.install({
      nodePath: process.execPath,
      cliEntryPath: managedCli,
      pluginVersion: '0.3.2',
    })
    assert.equal(res2.installed, true)
    const savedConfig2 = JSON.parse(await readFile(configPath, 'utf8')) as Record<string, unknown>
    assert.deepEqual((savedConfig2.plugins as Record<string, unknown>).allow, [
      'existing-plugin',
      'toktaken-telemetry',
    ])

    // Uninstall removes only TokTaken entries & files, keeping user config intact
    const un1 = await adapter.uninstall()
    assert.equal(un1.removed, true)
    const afterUn = JSON.parse(await readFile(configPath, 'utf8')) as Record<string, unknown>
    assert.deepEqual(afterUn.gateway, { port: 18789 })
    assert.deepEqual((afterUn.plugins as Record<string, unknown>).allow, ['existing-plugin'])
    assert.equal(
      Object.prototype.hasOwnProperty.call(
        (afterUn.plugins as Record<string, Record<string, unknown>>).entries,
        'toktaken-telemetry'
      ),
      false
    )
    assert.equal((await adapter.getStatus()).installed, false)

    // Idempotent second uninstall
    const un2 = await adapter.uninstall()
    assert.equal(un2.removed, false)
  })

  it('syncs SQLite (with WAL, active branch, incognito ignore, summary-only skip) and matches live plugin IDs 100%', async (t) => {
    if (!getDatabaseSync()) {
      t.skip('node:sqlite unavailable')
      return
    }
    const tmpHome = await mkdtemp(path.join(os.tmpdir(), 'tt-openclaw-sync-'))
    t.after(() => rm(tmpHome, { recursive: true, force: true }))

    const agentDir = path.join(tmpHome, '.openclaw', 'agents', 'main', 'agent')
    await mkdir(agentDir, { recursive: true })
    const dbPath = path.join(agentDir, 'openclaw-agent.sqlite')
    const incognitoPath = path.join(agentDir, 'incognito-openclaw-agent.sqlite')
    seedOpenClawSqlite(dbPath)
    seedOpenClawSqlite(incognitoPath)

    // Incognito DB must NEVER be discovered or read
    const sources = await discoverOpenClawDataSources(path.join(tmpHome, '.openclaw'))
    assert.equal(sources.length, 1)
    assert.equal(sources[0]!.filePath, dbPath)

    const adapter = createOpenClawAdapter({ homeDir: tmpHome, binaryName: null })
    const paths = resolveReporterPaths({ homeDir: tmpHome, env: {} })
    const cursorStore = new FileCursorStore(paths.cursorDir)
    const logger = createReporterLogger()

    const scan1 = await FileScanState.open(paths.scanStateDir, 'openclaw', cursorStore)
    const out1 = await adapter.collectTurns(
      { scanState: scan1 },
      { cursorStore, logger }
    )

    assert.equal(out1.turns.length, 1)
    const turn = out1.turns[0]!
    assert.equal(turn.sessionId, 'sess-sql-1')
    assert.equal(turn.turnId, 'sess-sql-1:entry:a2_final')
    assert.equal(turn.projectKey, 'toktaken')
    // Active branch only (a1_abandoned excluded!): 800+1200 input, 200+300 output
    assert.equal(turn.requests.length, 2)
    assert.equal(turn.requests[0]!.requestId, 'sess-sql-1:a1_active')
    assert.equal(turn.requests[1]!.requestId, 'sess-sql-1:a2_final')
    // Active duration = 1000ms + 1500ms = 2500ms (60s ask_user human wait excluded!)
    assert.equal(turn.durationMs, 2500)
    // No secret transcript text leaked
    const serialized = JSON.stringify(turn)
    assert.equal(serialized.includes('SECRET_SQL_'), false)
    assert.equal(serialized.includes('SECRET_Q'), false)
    assert.equal(serialized.includes('SECRET_ANSWER'), false)

    // Verify 100% identity parity against live OpenClawTelemetryCollector
    const liveCollector = new OpenClawTelemetryCollector({ llmOutputGraceMs: 500 })
    const liveEmission = liveCollector.onAgentEnd(
      {
        runId: 'live-parity-run',
        success: true,
        messages: [
          { id: 'u1', role: 'user', content: 'hi' },
          { id: 'a1_active', role: 'assistant', provider: 'anthropic', model: 'claude-sonnet-4-6', usage: { input: 800, output: 200 } },
          { id: 'a2_final', role: 'assistant', provider: 'anthropic', model: 'claude-sonnet-4-6', usage: { input: 1200, output: 300 } },
        ],
      },
      {
        runId: 'live-parity-run',
        sessionId: 'sess-sql-1',
        completedTurn: { sessionId: 'sess-sql-1', entryId: 'a2_final' },
      }
    )
    assert.ok(liveEmission)
    assert.equal(liveEmission.turn.sessionId, turn.sessionId)
    assert.equal(liveEmission.turn.turnId, turn.turnId)
    assert.deepEqual(
      liveEmission.turn.requests.map((r) => r.requestId),
      turn.requests.map((r) => r.requestId)
    )
    liveCollector.dispose()

    // Persist cursors + scan state; on a cleanly checkpointed WAL DB the first readOnly open
    // creates the empty -wal/-shm sidecars, so run one stabilizing scan and confirm the next skips.
    await cursorStore.setSessions('openclaw', out1.cursorUpdates)
    scan1.confirm(out1.cursorUpdates)
    await scan1.commit(true)

    const scan2 = await FileScanState.open(paths.scanStateDir, 'openclaw', cursorStore)
    const out2 = await adapter.collectTurns({ scanState: scan2 }, { cursorStore, logger })
    assert.equal(out2.turns.length, 0)
    await scan2.commit(true)

    const scan3 = await FileScanState.open(paths.scanStateDir, 'openclaw', cursorStore)
    const out3 = await adapter.collectTurns({ scanState: scan3 }, { cursorStore, logger })
    assert.equal(out3.turns.length, 0)
    assert.equal(scan3.stats.skipped, 1)

    // Verify --since returns partialCursorUpdates and leaves cursorUpdates empty
    const outSince = await adapter.collectTurns(
      { since: new Date('2026-12-27T00:00:00.000Z'), includeReported: true },
      { cursorStore, logger }
    )
    assert.equal(outSince.turns.length, 1)
    assert.equal(outSince.cursorUpdates.length, 0)
    assert.equal(outSince.partialCursorUpdates?.length, 1)

    // Also test Zstandard-compressed SQLite events when Node supports zstd
    if (typeof zlib.zstdCompressSync === 'function') {
      const zstdDb = path.join(tmpHome, 'zstd-agent.sqlite')
      seedOpenClawSqlite(zstdDb, { useZstd: true })
      const zstdSessions = readOpenClawSqliteSessions(zstdDb, 'main')
      const sql1 = zstdSessions.find((s) => s.session.sessionId === 'sess-sql-1')
      assert.ok(sql1)
      const extracted = extractTurnsFromOpenClawSession(sql1)
      assert.equal(extracted.turns.length, 1)
      assert.equal(extracted.turns[0]!.turnId, 'sess-sql-1:entry:a2_final')
    }
  })

  it('buffers offline plugin hook events in DiskSpoolStore and recovers via local RelayServer to mock upstream', async (t) => {
    const tmpHome = await mkdtemp(path.join(os.tmpdir(), 'tt-openclaw-relay-'))
    t.after(() => rm(tmpHome, { recursive: true, force: true }))

    // Start local mock TokTaken API server
    const receivedTurns: TelemetryTurnIngestInput[] = []
    const receivedRealtime: TelemetryRealtimeIngestInput[] = []
    const server = http.createServer(async (req, res) => {
      if (req.method !== 'POST') {
        res.writeHead(404)
        res.end()
        return
      }
      const chunks: Buffer[] = []
      for await (const chunk of req) chunks.push(Buffer.from(chunk))
      const raw = Buffer.concat(chunks).toString('utf8').trim()
      const body = (raw ? JSON.parse(raw) : {}) as Record<string, unknown>

      if (req.url === '/api/v1/ingest/turns/batch') {
        const turns = (body.turns ?? []) as TelemetryTurnIngestInput[]
        receivedTurns.push(...turns)
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(
          JSON.stringify({
            data: {
              totalTurns: turns.length,
              acceptedTurns: turns.length,
              duplicateTurns: 0,
              acceptedRequests: turns.reduce((acc, item) => acc + item.requests.length, 0),
              driver: 'mock',
              results: turns.map((item) => ({
                sessionId: item.sessionId,
                turnId: item.turnId,
                deviceId: 'dev-mock',
                acceptedRequests: item.requests.length,
                duplicate: false,
                driver: 'mock',
              })),
            },
          })
        )
        return
      }
      if (req.url === '/api/v1/ingest/turns') {
        const turn = body as unknown as TelemetryTurnIngestInput
        receivedTurns.push(turn)
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(
          JSON.stringify({
            data: {
              sessionId: turn.sessionId,
              turnId: turn.turnId,
              deviceId: 'dev-mock',
              acceptedRequests: turn.requests.length,
              duplicate: false,
              driver: 'mock',
            },
          })
        )
        return
      }
      if (req.url === '/api/v1/ingest/realtime') {
        receivedRealtime.push(body as unknown as TelemetryRealtimeIngestInput)
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ data: { acceptedRequests: (body.requests as unknown[])?.length ?? 0 } }))
        return
      }
      res.writeHead(404)
      res.end()
    })

    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    t.after(() => new Promise<void>((resolve) => server.close(() => resolve())))
    const port = (server.address() as { port: number }).port

    const paths = resolveReporterPaths({ homeDir: tmpHome, env: {} })
    await writeStoredConfig(
      {
        upstreams: [
          {
            name: 'primary',
            apiUrl: `http://127.0.0.1:${port}`,
            deviceKey: 'tt_dev_openclaw_test_key',
            enabled: true,
          },
        ],
      },
      paths
    )

    // Phase 1: Relay is NOT running (offline) — hook bridge writes durably to DiskSpoolStore without throwing!
    const bridge = createOpenClawHookBridge({
      homeDir: tmpHome,
      paths,
      env: {},
      pluginConfig: { coalesceMs: 50, llmOutputGraceMs: 50 },
    })

    const t0 = Date.parse('2026-12-28T15:00:00.000Z')
    bridge.handleHook(
      'model_call_ended',
      { runId: 'r-offline', callId: 'c1', provider: 'openai', model: 'gpt-5.4', durationMs: 420, outcome: 'completed' },
      { runId: 'r-offline', sessionId: 'sess-offline-1', workspaceDir: '/tmp/my-app' }
    )
    bridge.handleHook(
      'agent_end',
      {
        runId: 'r-offline',
        success: true,
        messages: [
          { id: 'm1', role: 'assistant', provider: 'openai', model: 'gpt-5.4', usage: { input: 350, output: 150 } },
        ],
      },
      {
        runId: 'r-offline',
        sessionId: 'sess-offline-1',
        workspaceDir: '/tmp/my-app',
        completedTurn: { sessionId: 'sess-offline-1', entryId: 'm1' },
      }
    )

    await bridge.delivery.flush(1000)

    const spool = new DiskSpoolStore({ spoolDir: paths.spoolDir, deadLetterDir: paths.deadLetterDir })
    assert.equal(await spool.count(), 1, 'Offline turn must be safely persisted in DiskSpoolStore')
    assert.equal(receivedTurns.length, 0)

    // Phase 2: Start local singleton RelayServer and drain backlog + live realtime pulse!
    const relayServer = new RelayServer({
      paths,
      env: {},
      coalesceMs: 50,
      idleTimeoutMs: 60_000,
    })
    await relayServer.start()
    t.after(() => relayServer.stop())

    // Trigger live second turn while relay is up
    bridge.handleHook(
      'agent_end',
      {
        runId: 'r-online',
        success: true,
        messages: [
          { id: 'm2', role: 'assistant', provider: 'openai', model: 'gpt-5.4', usage: { input: 600, output: 250 } },
        ],
      },
      {
        runId: 'r-online',
        sessionId: 'sess-offline-1',
        workspaceDir: '/tmp/my-app',
        completedTurn: { sessionId: 'sess-offline-1', entryId: 'm2' },
      }
    )
    await bridge.dispose(1000)

    const relayClient = new RelayClient({ socketPath: paths.relaySocketPath })
    const flushRes = await relayClient.requestFlush({ wait: true })
    assert.equal(flushRes.ok, true)
    assert.equal(flushRes.viaRelay, true)
    // Stop relay cleanly so its 50ms realtime coalescer drains before asserting
    await relayServer.stop()

    assert.equal(await spool.count(), 0)
    assert.equal(receivedTurns.length, 2)
    assert.deepEqual(
      receivedTurns.map((item) => item.turnId).sort(),
      ['sess-offline-1:entry:m1', 'sess-offline-1:entry:m2']
    )
    assert.ok(receivedRealtime.length >= 1)
    assert.equal(receivedRealtime[0]!.harness, 'openclaw')
  })

  it('syncs legacy JSONL transcripts and supports fail-open CLI handleHook fallback', async (t) => {
    const tmpHome = await mkdtemp(path.join(os.tmpdir(), 'tt-openclaw-jsonl-'))
    t.after(() => rm(tmpHome, { recursive: true, force: true }))

    const sessionsDir = path.join(tmpHome, '.openclaw', 'agents', 'ops', 'sessions')
    await mkdir(sessionsDir, { recursive: true })
    const t0 = Date.parse('2026-12-27T16:00:00.000Z')
    const jsonlPath = path.join(sessionsDir, 'sess-jsonl-99.jsonl')
    await writeFile(
      jsonlPath,
      [
        JSON.stringify({ type: 'session', id: 'sess-jsonl-99', cwd: '/work/demo-app', timestamp: t0 }),
        JSON.stringify({
          type: 'message',
          id: 'u1',
          timestamp: t0,
          message: { role: 'user', content: 'PRIVATE_JSONL_PROMPT' },
        }),
        JSON.stringify({
          type: 'message',
          id: 'a1',
          parentId: 'u1',
          timestamp: t0 + 900,
          message: {
            role: 'assistant',
            provider: 'google',
            model: 'gemini-2.5-pro',
            durationMs: 900,
            stopReason: 'end_turn',
            content: 'PRIVATE_JSONL_REPLY',
            usage: { input: 450, output: 180, cacheRead: 50 },
          },
        }),
      ].join('\n') + '\n',
      'utf8'
    )

    const adapter = createOpenClawAdapter({ homeDir: tmpHome, binaryName: null })
    const paths = resolveReporterPaths({ homeDir: tmpHome, env: {} })
    const cursorStore = new FileCursorStore(paths.cursorDir)
    const logger = createReporterLogger()
    const config = await loadReporterConfig({ paths, env: {} })

    const hookOut = await adapter.handleHook({
      event: 'agent_end',
      rawStdin: JSON.stringify({ sessionId: 'sess-jsonl-99' }),
      cliCommand: { nodePath: process.execPath, cliEntryPath: 'toktaken' },
      config,
      cursorStore,
      logger,
      now: new Date(t0 + 1000),
    })
    assert.equal(hookOut.turns.length, 1)
    assert.equal(hookOut.turns[0]!.sessionId, 'sess-jsonl-99')
    assert.equal(hookOut.turns[0]!.turnId, 'sess-jsonl-99:entry:a1')
    assert.equal(hookOut.turns[0]!.projectKey, 'demo-app')
    assert.equal(hookOut.turns[0]!.requests[0]!.usage.inputTokens, 450)
    assert.equal(JSON.stringify(hookOut).includes('PRIVATE_JSONL_'), false)

    // Corrupt stdin fails open with empty turns
    const badOut = await adapter.handleHook({
      event: 'agent_end',
      rawStdin: '{not-json',
      cliCommand: { nodePath: process.execPath, cliEntryPath: 'toktaken' },
      config,
      cursorStore,
      logger,
      now: new Date(t0 + 1000),
    })
    assert.equal(badOut.turns.length, 0)
  })
})
