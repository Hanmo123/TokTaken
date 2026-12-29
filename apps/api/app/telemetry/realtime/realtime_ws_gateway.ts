import { ServerResponse, type IncomingMessage, type Server as HttpServer } from 'node:http'
import type { Server as HttpsServer } from 'node:https'
import type { Duplex } from 'node:stream'
import { configProvider } from '@adonisjs/core'
import { HttpContext } from '@adonisjs/core/http'
import { Logger } from '@adonisjs/core/logger'
import type { ApplicationService } from '@adonisjs/core/types'
import { Session } from '@adonisjs/session'
import type { ResolvedSessionConfig } from '@adonisjs/session/types'
import {
  REALTIME_WS_DASHBOARD_PATH,
  REALTIME_WS_INGEST_PATH,
  REALTIME_WS_MAX_PAYLOAD_BYTES,
  TOKTAKEN_CLIENT_VERSION_HEADER,
  type TelemetryIngestWsServerMessage,
  type TelemetryRealtimeWsServerMessage,
} from '@toktaken/shared'
import { errors as vineErrors } from '@vinejs/vine'
import { WebSocket, WebSocketServer, type RawData } from 'ws'
import { readBrowserUserId } from '#auth/session/browser_session'
import type { AuthenticatedDeviceContext } from '#dtos/device_dto'
import { InvalidDeviceKeyException } from '#exceptions/device_exception'
import DomainException from '#exceptions/domain_exception'
import { OrganizationNotFoundException } from '#exceptions/organization_exception'
import { TelemetryPayloadValidationException } from '#exceptions/telemetry_exception'
import type OrganizationRepository from '#repositories/organization_repository'
import UserRepository from '#repositories/user_repository'
import type DeviceAuthService from '#services/device_auth_service'
import type TelemetryAnalyticsService from '#services/telemetry_analytics_service'
import type TelemetryIngestService from '#services/telemetry_ingest_service'
import type { TelemetryStoreContract } from '#telemetry/contracts/telemetry_store_contract'
import type { RealtimeTelemetryStoreContract } from '#telemetry/realtime/realtime_store_contract'
import { ingestRealtimeValidator, ingestTurnBatchValidator } from '#validators/telemetry'

const DIRTY_PUSH_DEBOUNCE_MS = 200
const DEVICE_REVOKED_WS_CLOSE_CODE = 4001

type UpgradeableHttpServer = HttpServer | HttpsServer

interface DashboardClientSession {
  ws: WebSocket
  userId: number
  subscribedPersonal: boolean
  subscribedOrganizationIds: Set<number>
}

export interface RealtimeWsGatewayOptions {
  pushDebounceMs?: number
}

/**
 * Dual-channel WebSocket gateway sharing the AdonisJS Node HTTP server:
 * - `/api/v1/ws/ingest`: Device-key authenticated persistent ingest multiplex
 *   (`realtime` pulses + `turns` durable batches + `ping`/`pong`).
 * - `/api/v1/ws/realtime`: Browser session-cookie authenticated live dashboard push
 *   (`subscribe`/`unsubscribe` for `personal` and `organization` scopes + 200ms coalesced snapshots).
 */
export default class RealtimeWsGateway {
  readonly #ingestWss: WebSocketServer
  readonly #dashboardWss: WebSocketServer
  readonly #attachedServers = new WeakMap<UpgradeableHttpServer, () => void>()
  readonly #detachCallbacks = new Set<() => void>()
  readonly #ingestSocketsByDeviceId = new Map<string, Set<WebSocket>>()
  readonly #dashboardSessions = new Set<DashboardClientSession>()
  readonly #pendingDirtyUserIds = new Set<number>()
  readonly #pushDebounceMs: number

  #dirtyFlushTimer: ReturnType<typeof setTimeout> | null = null
  #flushInFlight = false
  #sessionConfigPromise: Promise<ResolvedSessionConfig | null> | null = null
  readonly #unsubscribeDeviceInvalidation: () => void
  readonly #unsubscribeDirtyUsers: () => void

  constructor(
    private readonly app: ApplicationService,
    private readonly deviceAuthService: DeviceAuthService,
    private readonly telemetryIngestService: TelemetryIngestService,
    private readonly analyticsService: TelemetryAnalyticsService,
    private readonly organizationRepository: OrganizationRepository,
    private readonly realtimeStore: RealtimeTelemetryStoreContract,
    private readonly telemetryStore: TelemetryStoreContract,
    options: RealtimeWsGatewayOptions = {}
  ) {
    this.#pushDebounceMs = options.pushDebounceMs ?? DIRTY_PUSH_DEBOUNCE_MS
    this.#ingestWss = new WebSocketServer({
      noServer: true,
      maxPayload: REALTIME_WS_MAX_PAYLOAD_BYTES,
    })
    this.#dashboardWss = new WebSocketServer({
      noServer: true,
      maxPayload: REALTIME_WS_MAX_PAYLOAD_BYTES,
    })

    this.#unsubscribeDeviceInvalidation = this.deviceAuthService.onDeviceInvalidated(
      (deviceId, { disconnectSockets }) => {
        if (disconnectSockets) {
          this.#disconnectDeviceIngestSockets(deviceId)
        }
      }
    )

    this.#unsubscribeDirtyUsers = this.realtimeStore.onUsersDirty((dirtyUserIds) => {
      this.#scheduleDirtyPush(dirtyUserIds)
    })
  }

  attachToServer(httpServer: UpgradeableHttpServer): () => void {
    const existingDetach = this.#attachedServers.get(httpServer)
    if (existingDetach) {
      return existingDetach
    }

    const onUpgrade = (req: IncomingMessage, socket: Duplex, head: Buffer) => {
      socket.on('error', () => {
        // Guard against unhandled raw socket resets before WebSocket upgrade completes.
      })

      let parsedUrl: URL
      try {
        parsedUrl = new URL(req.url ?? '/', 'http://localhost')
      } catch {
        rejectUpgrade(socket, 400, 'Bad Request')
        return
      }

      if (parsedUrl.pathname === REALTIME_WS_INGEST_PATH) {
        void this.#handleIngestUpgrade(req, socket, head)
        return
      }

      if (parsedUrl.pathname === REALTIME_WS_DASHBOARD_PATH) {
        void this.#handleDashboardUpgrade(req, socket, head, parsedUrl)
        return
      }

      if (httpServer.listenerCount('upgrade') <= 1) {
        rejectUpgrade(socket, 404, 'Not Found')
      }
    }

    httpServer.on('upgrade', onUpgrade)

    let detached = false
    const detach = () => {
      if (detached) {
        return
      }
      detached = true
      httpServer.off('upgrade', onUpgrade)
      this.#attachedServers.delete(httpServer)
      this.#detachCallbacks.delete(detach)
    }

    this.#attachedServers.set(httpServer, detach)
    this.#detachCallbacks.add(detach)
    return detach
  }

  async close(): Promise<void> {
    if (this.#dirtyFlushTimer !== null) {
      clearTimeout(this.#dirtyFlushTimer)
      this.#dirtyFlushTimer = null
    }
    this.#pendingDirtyUserIds.clear()

    this.#unsubscribeDeviceInvalidation()
    this.#unsubscribeDirtyUsers()

    for (const detach of [...this.#detachCallbacks]) {
      detach()
    }

    for (const client of this.#ingestWss.clients) {
      try {
        client.close(1001, 'Server shutting down')
      } catch {
        client.terminate()
      }
    }

    for (const client of this.#dashboardWss.clients) {
      try {
        client.close(1001, 'Server shutting down')
      } catch {
        client.terminate()
      }
    }

    this.#ingestSocketsByDeviceId.clear()
    this.#dashboardSessions.clear()

    await Promise.all([
      new Promise<void>((resolve) => this.#ingestWss.close(() => resolve())),
      new Promise<void>((resolve) => this.#dashboardWss.close(() => resolve())),
    ])
  }

  async #handleIngestUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer): Promise<void> {
    let deviceContext: AuthenticatedDeviceContext
    try {
      const authHeader = firstHeaderValue(req.headers['authorization'])
      const keyHeader = firstHeaderValue(req.headers['x-toktaken-device-key'])
      const rawKey = this.deviceAuthService.extractKeyFromHeaders(authHeader, keyHeader)
      const clientVersion = this.deviceAuthService.extractClientVersionFromHeaders(
        firstHeaderValue(req.headers[TOKTAKEN_CLIENT_VERSION_HEADER]),
        firstHeaderValue(req.headers['user-agent'])
      )
      deviceContext = await this.deviceAuthService.authenticate(rawKey, extractClientIp(req), {
        clientVersion,
      })
    } catch {
      rejectUpgrade(socket, 401, 'Unauthorized')
      return
    }

    if (socket.destroyed || !socket.writable) {
      return
    }

    this.#ingestWss.handleUpgrade(req, socket, head, (ws) => {
      this.#ingestWss.emit('connection', ws, req)
      this.#onIngestConnection(ws, deviceContext)
    })
  }

  #onIngestConnection(ws: WebSocket, deviceContext: AuthenticatedDeviceContext): void {
    let deviceSockets = this.#ingestSocketsByDeviceId.get(deviceContext.deviceId)
    if (!deviceSockets) {
      deviceSockets = new Set<WebSocket>()
      this.#ingestSocketsByDeviceId.set(deviceContext.deviceId, deviceSockets)
    }
    deviceSockets.add(ws)

    ws.on('error', () => {
      // Handled via close cleanup.
    })

    ws.on('close', () => {
      const sockets = this.#ingestSocketsByDeviceId.get(deviceContext.deviceId)
      if (sockets) {
        sockets.delete(ws)
        if (sockets.size === 0) {
          this.#ingestSocketsByDeviceId.delete(deviceContext.deviceId)
        }
      }
    })

    ws.on('message', (rawData, isBinary) => {
      void this.#handleIngestMessage(ws, deviceContext, rawData, isBinary)
    })
  }

  async #handleIngestMessage(
    ws: WebSocket,
    deviceContext: AuthenticatedDeviceContext,
    rawData: RawData,
    isBinary: boolean
  ): Promise<void> {
    if (isBinary) {
      sendJson(ws, {
        type: 'error',
        code: 'E_INVALID_JSON',
        message: 'Binary WebSocket frames are not supported.',
      } satisfies TelemetryIngestWsServerMessage)
      return
    }

    const parsed = parseJsonObject(rawData)
    if (!parsed) {
      sendJson(ws, {
        type: 'error',
        code: 'E_INVALID_JSON',
        message: 'WebSocket message must be a valid JSON object.',
      } satisfies TelemetryIngestWsServerMessage)
      return
    }

    const msgType = parsed.type
    if (msgType === 'ping') {
      const ts = typeof parsed.ts === 'number' && Number.isFinite(parsed.ts) ? parsed.ts : undefined
      sendJson(ws, {
        type: 'pong',
        ...(ts !== undefined ? { ts } : {}),
      } satisfies TelemetryIngestWsServerMessage)
      return
    }

    if (msgType === 'realtime') {
      const seq =
        typeof parsed.seq === 'number' && Number.isFinite(parsed.seq) ? parsed.seq : undefined

      try {
        const validated = await ingestRealtimeValidator.validate(parsed.payload)
        const acceptedRequests = this.telemetryIngestService.ingestRealtime(
          validated,
          deviceContext
        )

        if (seq !== undefined) {
          sendJson(ws, {
            type: 'realtime_ack',
            seq,
            acceptedRequests,
          } satisfies TelemetryIngestWsServerMessage)
        }
      } catch (error) {
        if (
          error instanceof vineErrors.E_VALIDATION_ERROR ||
          error instanceof TelemetryPayloadValidationException
        ) {
          sendJson(ws, {
            type: 'error',
            ...(seq !== undefined ? { seq } : {}),
            code: 'E_VALIDATION_ERROR',
            message: extractValidationMessage(error),
          } satisfies TelemetryIngestWsServerMessage)
          return
        }

        sendJson(ws, {
          type: 'error',
          ...(seq !== undefined ? { seq } : {}),
          code: 'E_INTERNAL_ERROR',
          message: 'Failed to ingest realtime telemetry.',
        } satisfies TelemetryIngestWsServerMessage)
      }
      return
    }

    if (msgType === 'turns') {
      if (typeof parsed.seq !== 'number' || !Number.isFinite(parsed.seq)) {
        sendJson(ws, {
          type: 'error',
          code: 'E_VALIDATION_ERROR',
          message: 'Numeric "seq" is required for turns messages.',
        } satisfies TelemetryIngestWsServerMessage)
        return
      }

      const seq = parsed.seq
      try {
        const validated = await ingestTurnBatchValidator.validate({ turns: parsed.turns })
        const result = await this.telemetryIngestService.ingestTurnBatch(validated, deviceContext)
        sendJson(ws, {
          type: 'turns_ack',
          seq,
          data: result,
        } satisfies TelemetryIngestWsServerMessage)
      } catch (error) {
        sendJson(ws, classifyTurnsIngestError(seq, error))
      }
      return
    }

    sendJson(ws, {
      type: 'error',
      code: 'E_UNSUPPORTED_MESSAGE_TYPE',
      message: 'Unsupported WebSocket message type.',
    } satisfies TelemetryIngestWsServerMessage)
  }

  #disconnectDeviceIngestSockets(deviceId: string): void {
    const sockets = this.#ingestSocketsByDeviceId.get(deviceId)
    if (!sockets || sockets.size === 0) {
      return
    }

    for (const ws of [...sockets]) {
      try {
        ws.close(DEVICE_REVOKED_WS_CLOSE_CODE, 'Device key invalidated')
      } catch {
        ws.terminate()
      }
    }
    this.#ingestSocketsByDeviceId.delete(deviceId)
  }

  async #handleDashboardUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
    parsedUrl: URL
  ): Promise<void> {
    let userId: number
    try {
      userId = await this.#authenticateWebSessionUserId(req)
    } catch {
      rejectUpgrade(socket, 401, 'Unauthorized')
      return
    }

    if (socket.destroyed || !socket.writable) {
      return
    }

    this.#dashboardWss.handleUpgrade(req, socket, head, (ws) => {
      this.#dashboardWss.emit('connection', ws, req)
      this.#onDashboardConnection(ws, userId, parsedUrl)
    })
  }

  async #authenticateWebSessionUserId(req: IncomingMessage): Promise<number> {
    const [server, emitter, authManager, sessionConfig, users] = await Promise.all([
      this.app.container.make('server'),
      this.app.container.make('emitter'),
      this.app.container.make('auth.manager'),
      this.#getResolvedSessionConfig(),
      this.app.container.make(UserRepository),
    ])

    const dummyRes = new ServerResponse(req)
    const resolver = this.app.container.createResolver()
    const httpReq = server.createRequest(req, dummyRes)
    const httpRes = server.createResponse(req, dummyRes)
    const ctx = server.createHttpContext(httpReq, httpRes, resolver)

    ctx.containerResolver.bindValue(HttpContext, ctx)
    ctx.containerResolver.bindValue(Logger, ctx.logger)

    if (sessionConfig && sessionConfig.enabled) {
      const storeFactory = sessionConfig.stores[sessionConfig.store]
      if (storeFactory) {
        ctx.session = new Session(sessionConfig, storeFactory, emitter, ctx)
        await ctx.session.initiate(true)
      }
    }

    ctx.auth = authManager.createAuthenticator(ctx)
    return readBrowserUserId(ctx, users)
  }

  async #getResolvedSessionConfig(): Promise<ResolvedSessionConfig | null> {
    if (this.#sessionConfigPromise === null) {
      const sessionConfigProvider = this.app.config.get<unknown>('session', null)
      if (!sessionConfigProvider) {
        this.#sessionConfigPromise = Promise.resolve(null)
      } else {
        this.#sessionConfigPromise = configProvider.resolve<ResolvedSessionConfig>(
          this.app,
          sessionConfigProvider
        )
      }
    }
    return this.#sessionConfigPromise
  }

  #onDashboardConnection(ws: WebSocket, userId: number, parsedUrl: URL): void {
    const session: DashboardClientSession = {
      ws,
      userId,
      subscribedPersonal: false,
      subscribedOrganizationIds: new Set<number>(),
    }
    this.#dashboardSessions.add(session)

    ws.on('error', () => {
      // Handled via close cleanup.
    })

    ws.on('close', () => {
      session.subscribedPersonal = false
      session.subscribedOrganizationIds.clear()
      this.#dashboardSessions.delete(session)
    })

    ws.on('message', (rawData, isBinary) => {
      void this.#handleDashboardMessage(session, rawData, isBinary)
    })

    const initialScope = parsedUrl.searchParams.get('scope')
    if (initialScope === 'personal') {
      void this.#subscribePersonal(session)
    } else if (initialScope === 'organization') {
      const rawOrgId = parsedUrl.searchParams.get('organizationId')
      const orgId = rawOrgId !== null && rawOrgId.trim().length > 0 ? Number(rawOrgId) : Number.NaN
      void this.#subscribeOrganization(session, orgId)
    } else if (initialScope !== null && initialScope.trim().length > 0) {
      sendJson(ws, {
        type: 'error',
        code: 'E_INVALID_SCOPE',
        message: 'Realtime scope must be "personal" or "organization".',
      } satisfies TelemetryRealtimeWsServerMessage)
    }
  }

  async #handleDashboardMessage(
    session: DashboardClientSession,
    rawData: RawData,
    isBinary: boolean
  ): Promise<void> {
    if (isBinary) {
      sendJson(session.ws, {
        type: 'error',
        code: 'E_INVALID_JSON',
        message: 'Binary WebSocket frames are not supported.',
      } satisfies TelemetryRealtimeWsServerMessage)
      return
    }

    const parsed = parseJsonObject(rawData)
    if (!parsed) {
      sendJson(session.ws, {
        type: 'error',
        code: 'E_INVALID_JSON',
        message: 'WebSocket message must be a valid JSON object.',
      } satisfies TelemetryRealtimeWsServerMessage)
      return
    }

    const msgType = parsed.type
    if (msgType === 'ping') {
      const ts = typeof parsed.ts === 'number' && Number.isFinite(parsed.ts) ? parsed.ts : undefined
      sendJson(session.ws, {
        type: 'pong',
        ...(ts !== undefined ? { ts } : {}),
      } satisfies TelemetryRealtimeWsServerMessage)
      return
    }

    if (msgType === 'subscribe') {
      if (parsed.scope === 'personal') {
        await this.#subscribePersonal(session)
        return
      }
      if (parsed.scope === 'organization') {
        const orgId = typeof parsed.organizationId === 'number' ? parsed.organizationId : Number.NaN
        await this.#subscribeOrganization(session, orgId)
        return
      }

      sendJson(session.ws, {
        type: 'error',
        code: 'E_INVALID_SCOPE',
        message: 'Realtime scope must be "personal" or "organization".',
      } satisfies TelemetryRealtimeWsServerMessage)
      return
    }

    if (msgType === 'unsubscribe') {
      if (parsed.scope === 'personal') {
        session.subscribedPersonal = false
        return
      }
      if (parsed.scope === 'organization') {
        if (
          typeof parsed.organizationId === 'number' &&
          Number.isInteger(parsed.organizationId) &&
          parsed.organizationId > 0
        ) {
          session.subscribedOrganizationIds.delete(parsed.organizationId)
        } else {
          session.subscribedOrganizationIds.clear()
        }
        return
      }

      sendJson(session.ws, {
        type: 'error',
        code: 'E_INVALID_SCOPE',
        message: 'Realtime scope must be "personal" or "organization".',
      } satisfies TelemetryRealtimeWsServerMessage)
      return
    }

    sendJson(session.ws, {
      type: 'error',
      code: 'E_UNSUPPORTED_MESSAGE_TYPE',
      message: 'Unsupported WebSocket message type.',
    } satisfies TelemetryRealtimeWsServerMessage)
  }

  async #subscribePersonal(session: DashboardClientSession): Promise<void> {
    session.subscribedPersonal = true
    try {
      const data = await this.analyticsService.getPersonalRealtime(session.userId)
      if (session.subscribedPersonal && session.ws.readyState === WebSocket.OPEN) {
        sendJson(session.ws, {
          type: 'snapshot',
          scope: 'personal',
          data,
        } satisfies TelemetryRealtimeWsServerMessage)
      }
    } catch {
      if (session.ws.readyState === WebSocket.OPEN) {
        sendJson(session.ws, {
          type: 'error',
          code: 'E_REALTIME_SNAPSHOT_FAILED',
          message: 'Failed to load personal realtime snapshot.',
          scope: 'personal',
        } satisfies TelemetryRealtimeWsServerMessage)
      }
    }
  }

  async #subscribeOrganization(
    session: DashboardClientSession,
    organizationId: number
  ): Promise<void> {
    if (!Number.isInteger(organizationId) || organizationId <= 0) {
      sendJson(session.ws, {
        type: 'error',
        code: 'E_ORGANIZATION_NOT_FOUND',
        message: 'A valid positive integer organizationId is required.',
        scope: 'organization',
        ...(Number.isFinite(organizationId) ? { organizationId } : {}),
      } satisfies TelemetryRealtimeWsServerMessage)
      return
    }

    try {
      const data = await this.analyticsService.getOrganizationRealtime(
        session.userId,
        organizationId
      )
      if (session.ws.readyState === WebSocket.OPEN) {
        session.subscribedOrganizationIds.add(organizationId)
        sendJson(session.ws, {
          type: 'snapshot',
          scope: 'organization',
          organizationId,
          data,
        } satisfies TelemetryRealtimeWsServerMessage)
      }
    } catch (error) {
      session.subscribedOrganizationIds.delete(organizationId)
      if (error instanceof OrganizationNotFoundException) {
        sendJson(session.ws, {
          type: 'error',
          code: 'E_ORGANIZATION_NOT_FOUND',
          message: error.message,
          scope: 'organization',
          organizationId,
        } satisfies TelemetryRealtimeWsServerMessage)
        return
      }

      sendJson(session.ws, {
        type: 'error',
        code: 'E_REALTIME_SNAPSHOT_FAILED',
        message: 'Failed to load organization realtime snapshot.',
        scope: 'organization',
        organizationId,
      } satisfies TelemetryRealtimeWsServerMessage)
    }
  }

  #scheduleDirtyPush(dirtyUserIds: ReadonlySet<number>): void {
    if (this.#dashboardSessions.size === 0 || dirtyUserIds.size === 0) {
      return
    }

    for (const userId of dirtyUserIds) {
      this.#pendingDirtyUserIds.add(userId)
    }

    this.#ensureFlushTimer()
  }

  #ensureFlushTimer(): void {
    if (this.#dirtyFlushTimer !== null || this.#pendingDirtyUserIds.size === 0) {
      return
    }

    const timer = setTimeout(() => {
      this.#dirtyFlushTimer = null
      void this.#flushDirtySnapshots()
    }, this.#pushDebounceMs)
    timer.unref?.()
    this.#dirtyFlushTimer = timer
  }

  async #flushDirtySnapshots(): Promise<void> {
    if (this.#flushInFlight) {
      this.#ensureFlushTimer()
      return
    }

    if (this.#pendingDirtyUserIds.size === 0 || this.#dashboardSessions.size === 0) {
      this.#pendingDirtyUserIds.clear()
      return
    }

    this.#flushInFlight = true
    const dirtyUserIds = [...this.#pendingDirtyUserIds]
    const dirtyUserSet = new Set<number>(dirtyUserIds)
    this.#pendingDirtyUserIds.clear()

    try {
      await this.realtimeStore.ensureHydrated(this.telemetryStore)

      const personalSessionsByUserId = new Map<number, DashboardClientSession[]>()
      const orgSessionsByOrgId = new Map<number, DashboardClientSession[]>()

      for (const session of this.#dashboardSessions) {
        if (session.ws.readyState !== WebSocket.OPEN) {
          continue
        }

        if (session.subscribedPersonal && dirtyUserSet.has(session.userId)) {
          const list = personalSessionsByUserId.get(session.userId) ?? []
          list.push(session)
          personalSessionsByUserId.set(session.userId, list)
        }

        for (const orgId of session.subscribedOrganizationIds) {
          const list = orgSessionsByOrgId.get(orgId) ?? []
          list.push(session)
          orgSessionsByOrgId.set(orgId, list)
        }
      }

      const personalTasks = [...personalSessionsByUserId.entries()].map(
        async ([userId, sessions]) => {
          const data = await this.analyticsService.getPersonalRealtime(userId)
          for (const session of sessions) {
            if (session.subscribedPersonal && session.ws.readyState === WebSocket.OPEN) {
              sendJson(session.ws, {
                type: 'snapshot',
                scope: 'personal',
                data,
              } satisfies TelemetryRealtimeWsServerMessage)
            }
          }
        }
      )

      const candidateOrgIds = [...orgSessionsByOrgId.keys()]
      const orgTask = async () => {
        if (candidateOrgIds.length === 0) {
          return
        }

        const affectedOrgIds = await this.organizationRepository.findOrganizationIdsContainingUsers(
          candidateOrgIds,
          dirtyUserIds
        )

        await Promise.all(
          affectedOrgIds.map(async (orgId) => {
            const subscribers = orgSessionsByOrgId.get(orgId)
            if (!subscribers || subscribers.length === 0) {
              return
            }

            const members = await this.organizationRepository.listMembers(orgId)
            const memberIdSet = new Set<number>(members.map((member) => member.userId))
            const data = this.realtimeStore.buildOrganizationSnapshot(
              members.map((member) => ({
                userId: member.userId,
                displayName: member.displayName,
              }))
            )

            for (const session of subscribers) {
              if (!session.subscribedOrganizationIds.has(orgId)) {
                continue
              }
              if (!memberIdSet.has(session.userId)) {
                session.subscribedOrganizationIds.delete(orgId)
                continue
              }
              if (session.ws.readyState === WebSocket.OPEN) {
                sendJson(session.ws, {
                  type: 'snapshot',
                  scope: 'organization',
                  organizationId: orgId,
                  data,
                } satisfies TelemetryRealtimeWsServerMessage)
              }
            }
          })
        )
      }

      await Promise.all([...personalTasks, orgTask()])
    } catch {
      // Snapshot push failures should not crash the background debounce loop.
    } finally {
      this.#flushInFlight = false
      if (this.#pendingDirtyUserIds.size > 0) {
        this.#ensureFlushTimer()
      }
    }
  }
}

function rejectUpgrade(socket: Duplex, statusCode: 400 | 401 | 404, statusText: string): void {
  if (!socket.destroyed && socket.writable) {
    socket.write(
      `HTTP/1.1 ${statusCode} ${statusText}\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n${statusText}`
    )
  }
  socket.destroy()
}

function firstHeaderValue(value: string | string[] | undefined): string | null {
  if (typeof value === 'string') {
    return value
  }
  if (Array.isArray(value) && value.length > 0) {
    return value[0] ?? null
  }
  return null
}

function extractClientIp(req: IncomingMessage): string | null {
  const forwarded = firstHeaderValue(req.headers['x-forwarded-for'])
  if (forwarded) {
    const firstIp = forwarded.split(',')[0]?.trim()
    if (firstIp) {
      return firstIp
    }
  }
  return req.socket?.remoteAddress ?? null
}

function parseJsonObject(rawData: RawData): Record<string, unknown> | null {
  try {
    const text =
      typeof rawData === 'string'
        ? rawData
        : Buffer.isBuffer(rawData)
          ? rawData.toString('utf8')
          : Array.isArray(rawData)
            ? Buffer.concat(rawData).toString('utf8')
            : Buffer.from(rawData).toString('utf8')
    const parsed = JSON.parse(text) as unknown
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      return null
    }
    return parsed as Record<string, unknown>
  } catch {
    return null
  }
}

function sendJson(
  ws: WebSocket,
  payload: TelemetryIngestWsServerMessage | TelemetryRealtimeWsServerMessage
): void {
  if (ws.readyState !== WebSocket.OPEN) {
    return
  }
  try {
    ws.send(JSON.stringify(payload))
  } catch {
    // Ignore transient send errors on closing sockets.
  }
}

function extractValidationMessage(error: unknown): string {
  if (error instanceof vineErrors.E_VALIDATION_ERROR) {
    const messages = error.messages as unknown
    if (Array.isArray(messages) && messages.length > 0) {
      const first = messages[0] as { message?: string } | undefined
      if (first && typeof first.message === 'string' && first.message.length > 0) {
        return first.message
      }
    }
    return error.message
  }
  if (error instanceof Error && error.message) {
    return error.message
  }
  return 'Payload validation failed.'
}

function classifyTurnsIngestError(
  seq: number,
  error: unknown
): Extract<TelemetryIngestWsServerMessage, { type: 'turns_error' }> {
  if (error instanceof vineErrors.E_VALIDATION_ERROR) {
    return {
      type: 'turns_error',
      seq,
      code: 'E_VALIDATION_ERROR',
      message: extractValidationMessage(error),
      retryable: false,
    }
  }

  if (error instanceof InvalidDeviceKeyException) {
    return {
      type: 'turns_error',
      seq,
      code: error.code ?? 'E_INVALID_DEVICE_KEY',
      message: error.message,
      retryable: false,
      authFailure: true,
    }
  }

  if (error instanceof DomainException && error.status >= 400 && error.status < 500) {
    return {
      type: 'turns_error',
      seq,
      code: error.code ?? 'E_INVALID_TELEMETRY_PAYLOAD',
      message: error.message,
      retryable: false,
    }
  }

  return {
    type: 'turns_error',
    seq,
    code:
      error instanceof DomainException
        ? (error.code ?? 'E_TELEMETRY_INGEST_FAILED')
        : 'E_TELEMETRY_INGEST_FAILED',
    message: 'Temporary failure persisting telemetry turns.',
    retryable: true,
  }
}
