import type { MaybeRefOrGetter } from 'vue'
import type {
  RealtimeWsConnectionState,
  RealtimeWsSnapshotMessage,
  RealtimeWsTarget,
} from '~/lib/realtime-ws'
import { useQueryClient } from '@tanstack/vue-query'
import { computed, onScopeDispose, readonly, ref, toValue, watch } from 'vue'
import { queryKeys } from '~/lib/query-keys'
import {
  matchesRealtimeTarget,
  normalizeRealtimeTarget,
  toRealtimeTargetKey,
} from '~/lib/realtime-ws'
import { getRealtimeTelemetryWsManager } from '~/services/realtime-ws.service'

const INITIAL_BOOTSTRAP_TIMEOUT_MS = 1_500

export function publishRealtimeSnapshot(
  queryClient: ReturnType<typeof useQueryClient>,
  msg: RealtimeWsSnapshotMessage
) {
  const key =
    msg.scope === 'personal'
      ? queryKeys.analytics.personalRealtime()
      : queryKeys.analytics.organizationRealtime(msg.organizationId!)
  // Cancel the retryer before writing, even if the HTTP transport ignores AbortSignal.
  void queryClient.cancelQueries({ queryKey: key, exact: true })
  queryClient.setQueryData(key, msg.data)
}

export function useRealtimeWsSubscription(target: MaybeRefOrGetter<RealtimeWsTarget | null>) {
  const connectionState = ref<RealtimeWsConnectionState>('connecting')
  const bootstrapElapsed = ref(false)
  const isWsFallback = computed(
    () => connectionState.value === 'fallback' || bootstrapElapsed.value
  )

  const normalizedTarget = computed(() => normalizeRealtimeTarget(toValue(target)))
  const targetKey = computed(() => toRealtimeTargetKey(normalizedTarget.value))

  let reconnectFn = () => {}

  if (import.meta.client) {
    const queryClient = useQueryClient()
    const runtimeConfig = useRuntimeConfig()
    const manager = getRealtimeTelemetryWsManager(runtimeConfig.public.apiBaseUrl)

    connectionState.value = manager.getState()
    reconnectFn = () => manager.reconnect()

    let activeUnsubscribe: (() => void) | null = null
    let bootstrapTimer: ReturnType<typeof setTimeout> | null = null
    let hasSnapshotForTarget = false

    const clearBootstrapTimer = () => {
      if (bootstrapTimer !== null) {
        clearTimeout(bootstrapTimer)
        bootstrapTimer = null
      }
    }

    const startBootstrapTimer = () => {
      if (
        bootstrapTimer !== null ||
        hasSnapshotForTarget ||
        bootstrapElapsed.value ||
        !normalizedTarget.value ||
        (typeof document !== 'undefined' && document.visibilityState === 'hidden')
      ) {
        return
      }
      bootstrapTimer = setTimeout(() => {
        bootstrapTimer = null
        if (!hasSnapshotForTarget && normalizedTarget.value) {
          bootstrapElapsed.value = true
        }
      }, INITIAL_BOOTSTRAP_TIMEOUT_MS)
    }

    const offStatus = manager.onStatusChange((nextState) => {
      connectionState.value = nextState
      if (nextState === 'fallback') {
        clearBootstrapTimer()
      } else if (nextState === 'connecting') {
        hasSnapshotForTarget = false
        startBootstrapTimer()
      }
    })

    const onSnapshot = (msg: RealtimeWsSnapshotMessage) => {
      if (!matchesRealtimeTarget(msg, normalizedTarget.value)) return
      hasSnapshotForTarget = true
      clearBootstrapTimer()
      bootstrapElapsed.value = false

      publishRealtimeSnapshot(queryClient, msg)
    }

    const offInvalidated = manager.onInvalidated((target, revoked) => {
      if (toRealtimeTargetKey(target) !== targetKey.value) return
      hasSnapshotForTarget = false
      if (revoked && target.scope === 'organization') {
        const queryKey = queryKeys.analytics.organizationRealtime(target.organizationId)
        void queryClient.resetQueries({ queryKey, exact: true })
      }
      startBootstrapTimer()
    })

    const handleVisibilityChange = () => {
      if (typeof document === 'undefined') return
      if (document.visibilityState === 'hidden') clearBootstrapTimer()
      else startBootstrapTimer()
    }

    if (typeof document !== 'undefined') {
      document.addEventListener('visibilitychange', handleVisibilityChange)
    }

    watch(
      targetKey,
      () => {
        clearBootstrapTimer()
        activeUnsubscribe?.()
        activeUnsubscribe = null
        hasSnapshotForTarget = false
        bootstrapElapsed.value = false

        const current = normalizedTarget.value
        if (!current) return
        activeUnsubscribe = manager.subscribe(current, onSnapshot)
        startBootstrapTimer()
      },
      { immediate: true }
    )

    onScopeDispose(() => {
      clearBootstrapTimer()
      activeUnsubscribe?.()
      activeUnsubscribe = null
      offStatus()
      offInvalidated()
      if (typeof document !== 'undefined') {
        document.removeEventListener('visibilitychange', handleVisibilityChange)
      }
    })
  }

  return {
    connectionState: readonly(connectionState),
    isWsFallback,
    reconnect: () => reconnectFn(),
  }
}
