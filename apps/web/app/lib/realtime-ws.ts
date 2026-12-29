import type {
  OverviewRealtimeResponse,
  TelemetryRealtimeWsClientMessage,
  TelemetryRealtimeWsServerMessage,
} from '@toktaken/shared'
import { REALTIME_WS_DASHBOARD_PATH } from '@toktaken/shared'

export type RealtimeWsTarget =
  | { scope: 'personal' }
  | { scope: 'organization'; organizationId: number }

export type RealtimeWsConnectionState = 'connecting' | 'connected' | 'fallback'

export type RealtimeWsSnapshotMessage = Extract<
  TelemetryRealtimeWsServerMessage,
  { type: 'snapshot' }
>

export type RealtimeSnapshotListener = (message: RealtimeWsSnapshotMessage) => void
export type RealtimeStatusListener = (state: RealtimeWsConnectionState) => void

/** Discard personal dimensions from older organization servers during rollout. */
export function organizationRealtimeView(data: OverviewRealtimeResponse): OverviewRealtimeResponse {
  return { ...data, rankings: { members: data.rankings.members ?? [] } }
}

export function resolveRealtimeWsUrl(apiBaseUrl: string): string {
  const origin = typeof window !== 'undefined' ? window.location.origin : 'http://localhost:3333'
  const trimmed = apiBaseUrl.trim()
  const parsed = trimmed ? new URL(trimmed, origin) : new URL(origin)
  const protocol = parsed.protocol === 'https:' || parsed.protocol === 'wss:' ? 'wss:' : 'ws:'
  const basePath = parsed.pathname.replace(/\/+$/, '')
  return `${protocol}//${parsed.host}${basePath}${REALTIME_WS_DASHBOARD_PATH}`
}

export function normalizeRealtimeTarget(
  raw: RealtimeWsTarget | null | undefined
): RealtimeWsTarget | null {
  if (!raw) return null
  if (raw.scope === 'personal') return { scope: 'personal' }
  if (
    raw.scope === 'organization' &&
    typeof raw.organizationId === 'number' &&
    Number.isInteger(raw.organizationId) &&
    raw.organizationId > 0
  ) {
    return { scope: 'organization', organizationId: raw.organizationId }
  }
  return null
}

export function toRealtimeTargetKey(target: RealtimeWsTarget | null): string | null {
  if (!target) return null
  return target.scope === 'personal' ? 'personal' : `organization:${target.organizationId}`
}

export function toRealtimeScopeFrame(
  type: 'subscribe' | 'unsubscribe',
  target: RealtimeWsTarget
): TelemetryRealtimeWsClientMessage {
  return target.scope === 'personal'
    ? { type, scope: 'personal' }
    : { type, scope: 'organization', organizationId: target.organizationId }
}

export function matchesRealtimeTarget(
  message: RealtimeWsSnapshotMessage,
  target: RealtimeWsTarget | null
): boolean {
  if (!target || message.scope !== target.scope) return false
  return target.scope === 'personal' ? true : message.organizationId === target.organizationId
}

export function parseRealtimeServerMessage(raw: unknown): TelemetryRealtimeWsServerMessage | null {
  if (typeof raw !== 'string') return null
  try {
    return JSON.parse(raw) as TelemetryRealtimeWsServerMessage
  } catch {
    return null
  }
}

export function isDocumentHidden(): boolean {
  return typeof document !== 'undefined' && document.visibilityState === 'hidden'
}

export function detachAndCloseWebSocket(socket: WebSocket | null): void {
  if (!socket) return
  socket.onopen = null
  socket.onmessage = null
  socket.onerror = null
  socket.onclose = null
  if (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING) {
    socket.close(1000, 'client_idle')
  }
}

export class RealtimeSubscriptionRegistry {
  private readonly entries = new Map<string, { target: RealtimeWsTarget; count: number }>()

  get size(): number {
    return this.entries.size
  }

  retain(target: RealtimeWsTarget): string {
    const key = toRealtimeTargetKey(target) as string
    const existing = this.entries.get(key)
    if (existing) existing.count += 1
    else this.entries.set(key, { target, count: 1 })
    return key
  }

  release(key: string): boolean {
    const current = this.entries.get(key)
    if (!current || --current.count > 0) return false
    this.entries.delete(key)
    return true
  }

  targets(): RealtimeWsTarget[] {
    return Array.from(this.entries.values(), (entry) => entry.target)
  }
}
