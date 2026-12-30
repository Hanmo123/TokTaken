import type {
  ApiSuccessResponse,
  PatchPersonalProjectRequest,
  PatchPersonalProjectResponse,
  PersonalProjectDirectoryResponse,
  PersonalProjectEntry,
  PersonalProjectQueryParams,
  WireId,
} from '@toktaken/shared'
import { useApiClient } from '~/lib/api-client'
import { formatProjectShortCode } from '~/lib/personal-projects'

const LOOKUP_PAGE_SIZE = 100

/**
 * Pure HTTP transport adapter for the owner-only personal project directory endpoints.
 * UI components MUST NOT call services directly; consume via query/mutation composables.
 */
export const personalProjectService = {
  async fetchProjects(
    params: PersonalProjectQueryParams = {}
  ): Promise<PersonalProjectDirectoryResponse> {
    const client = useApiClient()
    const query: Record<string, string | number> = {}
    if (params.page !== undefined) query.page = params.page
    if (params.pageSize !== undefined) query.pageSize = params.pageSize
    const trimmedSearch = params.search?.trim()
    if (trimmedSearch) query.search = trimmedSearch

    const response = await client<ApiSuccessResponse<PersonalProjectDirectoryResponse>>(
      '/api/v1/me/projects',
      { query }
    )
    return response.data
  },

  /**
   * 按项目 ID 查找单条目录记录（用于实时榜入口加载与 409 冲突刷新版本）。
   * 通过 8 位短码精确过滤，如遇同短码分页则翻页直到找到或遍历完毕。
   */
  async fetchProjectById(projectId: WireId): Promise<PersonalProjectEntry | null> {
    const prefix = formatProjectShortCode(projectId, 8)
    let page = 1
    while (true) {
      const result = await personalProjectService.fetchProjects({
        page,
        pageSize: LOOKUP_PAGE_SIZE,
        search: prefix,
      })
      const match = result.entries.find((entry) => entry.projectId === projectId)
      if (match) return match
      if (page * result.pageSize >= result.total || result.entries.length === 0) {
        return null
      }
      page += 1
    }
  },

  async patchProject(
    projectId: WireId,
    payload: PatchPersonalProjectRequest
  ): Promise<PersonalProjectEntry> {
    const client = useApiClient()
    const response = await client<ApiSuccessResponse<PatchPersonalProjectResponse>>(
      `/api/v1/me/projects/${projectId}`,
      {
        method: 'PATCH',
        body: payload,
      }
    )
    return response.data.entry
  },
}
