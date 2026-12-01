import type {
  ContextOperationResult,
  LogEntry,
  PipelineTrace,
  RequestContext,
  SafeBotConfigResponse,
  StatusPayload,
  WorkspacePayload,
} from "./types";

export class AuthRequiredError extends Error {
  constructor() {
    super("请输入有效的 Admin 访问令牌。");
    this.name = "AuthRequiredError";
  }
}

export interface ApiClient {
  getStatus: (signal?: AbortSignal) => Promise<StatusPayload>;
  getLogs: (params: URLSearchParams, signal?: AbortSignal) => Promise<LogEntry[]>;
  streamLogs: (
    params: URLSearchParams,
    signal: AbortSignal,
    onEvent: (entry: LogEntry) => void
  ) => Promise<void>;
  getTraces: (params: URLSearchParams, signal?: AbortSignal) => Promise<PipelineTrace[]>;
  getTraceDetail: (traceId: string, signal?: AbortSignal) => Promise<PipelineTrace>;
  streamTraces: (
    params: URLSearchParams,
    signal: AbortSignal,
    onEvent: (trace: PipelineTrace) => void
  ) => Promise<void>;
  getBotConfig: (botId: string, signal?: AbortSignal) => Promise<SafeBotConfigResponse>;
  putBotConfig: (
    botId: string,
    patch: Record<string, unknown>
  ) => Promise<SafeBotConfigResponse>;
  previewContext: (
    botId: string,
    payload: { patch: Record<string, unknown>; group_id_text?: string },
    signal?: AbortSignal
  ) => Promise<RequestContext>;
  resetContext: (botId: string, groupId: string, clearHot: boolean) => Promise<ContextOperationResult>;
  compactContext: (botId: string, groupId: string) => Promise<ContextOperationResult>;
  getWorkspace: (botId: string, signal?: AbortSignal) => Promise<WorkspacePayload>;
  getWorkspaceImage: (botId: string, relPath: string, signal?: AbortSignal) => Promise<Blob>;
  reloadProfiles: () => Promise<{ ok: boolean }>;
  restartProcess: () => Promise<{ ok: boolean }>;
}

export function createApiClient(
  getToken: () => string,
  onAuthChange: (state: "online" | "auth") => void
): ApiClient {
  async function request(path: string, init: RequestInit = {}): Promise<Response> {
    const headers: Record<string, string> = {};
    const token = getToken();
    if (token) {
      headers.Authorization = `Bearer ${token}`;
    }
    if (init.body !== undefined) {
      headers["Content-Type"] = "application/json";
    }
    const response = await fetch(path, {
      ...init,
      headers,
      cache: "no-store",
    });
    if (response.status === 401) {
      onAuthChange("auth");
      throw new AuthRequiredError();
    }
    if (!response.ok) {
      const text = await response.text();
      throw new Error(text || `请求失败（HTTP ${response.status}）`);
    }
    onAuthChange("online");
    return response;
  }

  async function getJson<T>(path: string, init?: RequestInit): Promise<T> {
    const res = await request(path, init);
    return (await res.json()) as T;
  }

  async function streamEvents<T>(
    path: string,
    signal: AbortSignal,
    onEvent: (event: T) => void
  ): Promise<void> {
    const res = await request(path, { signal });
    if (!res.body) return;
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    try {
      while (!signal.aborted) {
        const { done, value } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let boundary = buffer.indexOf("\n\n");
        while (boundary >= 0) {
          const frame = buffer.slice(0, boundary);
          buffer = buffer.slice(boundary + 2);
          if (frame.startsWith("data: ")) {
            try {
              onEvent(JSON.parse(frame.slice(6)) as T);
            } catch {
              // Ignore malformed SSE frame.
            }
          }
          boundary = buffer.indexOf("\n\n");
        }
      }
    } finally {
      reader.releaseLock();
    }
  }

  return {
    getStatus: (signal) => getJson<StatusPayload>("/api/status", { signal }),
    getLogs: (params, signal) =>
      getJson<LogEntry[]>(`/api/logs?${params.toString()}`, { signal }),
    streamLogs: (params, signal, onEvent) =>
      streamEvents<LogEntry>(`/api/logs/stream?${params.toString()}`, signal, onEvent),
    getTraces: (params, signal) =>
      getJson<PipelineTrace[]>(`/api/traces?${params.toString()}`, { signal }),
    getTraceDetail: (traceId, signal) =>
      getJson<PipelineTrace>(`/api/traces/${encodeURIComponent(traceId)}`, { signal }),
    streamTraces: (params, signal, onEvent) =>
      streamEvents<PipelineTrace>(`/api/traces/stream?${params.toString()}`, signal, onEvent),
    getBotConfig: (botId, signal) =>
      getJson<SafeBotConfigResponse>(`/api/bots/${encodeURIComponent(botId)}/config`, { signal }),
    putBotConfig: (botId, patch) =>
      getJson<SafeBotConfigResponse>(`/api/bots/${encodeURIComponent(botId)}/config`, {
        method: "PUT",
        body: JSON.stringify(patch),
      }),
    previewContext: (botId, payload, signal) =>
      getJson<RequestContext>(`/api/bots/${encodeURIComponent(botId)}/context-preview`, {
        method: "POST",
        body: JSON.stringify(payload),
        signal,
      }),
    resetContext: (botId, groupId, clearHot) =>
      getJson<ContextOperationResult>(`/api/bots/${encodeURIComponent(botId)}/groups/${encodeURIComponent(groupId)}/context/reset`, {
        method: "POST",
        body: JSON.stringify({ clear_hot_memory: clearHot }),
      }),
    compactContext: (botId, groupId) =>
      getJson<ContextOperationResult>(`/api/bots/${encodeURIComponent(botId)}/groups/${encodeURIComponent(groupId)}/context/compact`, {
        method: "POST",
        body: "{}",
      }),
    getWorkspace: (botId, signal) =>
      getJson<WorkspacePayload>(`/api/bots/${encodeURIComponent(botId)}/workspace`, { signal }),
    getWorkspaceImage: async (botId, relPath, signal) => {
      const path = relPath.split("/").map(encodeURIComponent).join("/");
      const response = await request(`/api/bots/${encodeURIComponent(botId)}/workspace/file/${path}`, { signal });
      return response.blob();
    },
    reloadProfiles: () =>
      getJson<{ ok: boolean }>("/api/control/reload", { method: "POST", body: "{}" }),
    restartProcess: () =>
      getJson<{ ok: boolean }>("/api/control/restart", { method: "POST", body: "{}" }),
  };
}
