import { keepPreviousData, useQuery } from "@tanstack/vue-query";
import { computed } from "vue";
import { useRealtimeWsSubscription } from "~/composables/shared/useRealtimeWsSubscription";
import { queryKeys } from "~/lib/query-keys";
import { analyticsService } from "~/services/analytics.service";
import { getRealtimeTelemetryWsManager } from "~/services/realtime-ws.service";

const HTTP_FALLBACK_REFETCH_INTERVAL_MS = 30_000;

export function usePersonalRealtimeQuery() {
  const { isWsFallback, reconnect } = useRealtimeWsSubscription({
    scope: "personal",
  });
  const runtimeConfig = useRuntimeConfig();

  const query = useQuery({
    queryKey: queryKeys.analytics.personalRealtime(),
    queryFn: async () => {
      const fallback = await analyticsService.fetchPersonalRealtime();
      return (
        getRealtimeTelemetryWsManager(
          runtimeConfig.public.apiBaseUrl,
        ).getLatest({
          scope: "personal",
        })?.data ?? fallback
      );
    },
    enabled: isWsFallback,
    placeholderData: keepPreviousData,
    staleTime: 10_000,
    refetchInterval: computed(() =>
      isWsFallback.value ? HTTP_FALLBACK_REFETCH_INTERVAL_MS : false,
    ),
    retry: 1,
  });

  const isLoadFailed = computed(() => query.isError.value && !query.data.value);
  const isInitialLoading = computed(
    () => !query.data.value && !isLoadFailed.value,
  );

  const errorMessage = computed(() => {
    const err = query.error.value as {
      data?: { error?: { message?: string } };
    } | null;
    return err?.data?.error?.message ?? "请检查网络后重试。";
  });

  function refetch() {
    reconnect();
    return query.refetch();
  }

  return {
    ...query,
    refetch,
    realtime: computed(() => query.data.value ?? null),
    isInitialLoading,
    isLoadFailed,
    errorMessage,
  };
}
