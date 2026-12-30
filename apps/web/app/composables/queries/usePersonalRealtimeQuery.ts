import { keepPreviousData, useQuery } from '@tanstack/vue-query'
import { computed } from 'vue'
import { useAuthSessionQuery } from '~/composables/queries/useAuthSessionQuery'
import { useRealtimeWsSubscription } from '~/composables/shared/useRealtimeWsSubscription'
import { useWorkspaceScope } from '~/composables/shared/useWorkspaceScope'
import { queryKeys } from '~/lib/query-keys'
import { personalRealtimeView } from '~/lib/realtime-ws'
import { analyticsService } from '~/services/analytics.service'

const HTTP_FALLBACK_REFETCH_INTERVAL_MS = 30_000

export function usePersonalRealtimeQuery() {
  const { user } = useAuthSessionQuery()
  const { isOrganizationScope } = useWorkspaceScope()

  const userId = computed(() => user.value?.id ?? null)
  const isPersonalActive = computed(() => userId.value !== null && !isOrganizationScope.value)
  const wsTarget = computed(() => (isPersonalActive.value ? ({ scope: 'personal' } as const) : null))

  const { isWsFallback, reconnect } = useRealtimeWsSubscription(wsTarget, { userId })
  const shouldEnableHttp = computed(() => isPersonalActive.value && isWsFallback.value)

  const query = useQuery({
    queryKey: computed(() => queryKeys.analytics.personalRealtime(userId.value)),
    queryFn: () => analyticsService.fetchPersonalRealtime().then(personalRealtimeView),
    enabled: shouldEnableHttp,
    placeholderData: keepPreviousData,
    staleTime: 10_000,
    refetchInterval: computed(() =>
      shouldEnableHttp.value ? HTTP_FALLBACK_REFETCH_INTERVAL_MS : false
    ),
    retry: 1,
  })

  const isLoadFailed = computed(
    () => isPersonalActive.value && query.isError.value && !query.data.value
  )
  const isInitialLoading = computed(
    () => isPersonalActive.value && !query.data.value && !isLoadFailed.value
  )

  const errorMessage = computed(() => {
    const err = query.error.value as { data?: { error?: { message?: string } } } | null
    return err?.data?.error?.message ?? '请检查网络后重试。'
  })

  function refetch() {
    reconnect()
    return query.refetch()
  }

  return {
    ...query,
    refetch,
    realtime: computed(() => query.data.value ?? null),
    isInitialLoading,
    isLoadFailed,
    errorMessage,
  }
}
