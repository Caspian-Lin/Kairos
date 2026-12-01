import type {
  ActiveBotConfig,
  ConfigYaml,
  ContextOperationResult,
  LogEntry,
  PipelineTrace,
  RequestContext,
  StatusPayload,
  WorkspacePayload,
  YamlDiagnostic,
} from "./types";

export class AuthRequiredError extends Error {
  constructor() {
    super("请输入有效的 Admin 访问令牌。");
    this.name = "AuthRequiredError";
  }
}

const LOCAL_SESSION_KEY = "kairos.admin.local-session";

export function readLocalAdminSession(): string {
  try {
    return window.sessionStorage.getItem(LOCAL_SESSION_KEY) ?? "";
  } catch {
    return "";
  }
}

export function writeLocalAdminSession(token: string): void {
  try {
    if (token) window.sessionStorage.setItem(LOCAL_SESSION_KEY, token);
    else window.sessionStorage.removeItem(LOCAL_SESSION_KEY);
  } catch {
    // The tab can still use the session in memory when storage is unavailable.
  }
}

export function redeemLocalLoginFragment(): Promise<string | null> | null {
  const ticket = new URLSearchParams(window.location.hash.slice(1)).get("login");
  if (ticket === null) return null;
  window.history.replaceState(window.history.state, "", window.location.pathname + window.location.search);
  return exchangeLocalLogin(ticket);
}

async function exchangeLocalLogin(ticket: string): Promise<string | null> {
  try {
    const response = await fetch("/api/auth/local", {
      method: "POST",
      mode: "same-origin",
      credentials: "omit",
      redirect: "error",
      cache: "no-store",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ticket }),
    });
    if (!response.ok) return null;
    const result = (await response.json()) as { access_token?: unknown };
    return typeof result.access_token === "string" && result.access_token ? result.access_token : null;
  } catch {
    return null;
  }
}

export class YamlEditError extends Error {
  constructor(readonly diagnostic: YamlDiagnostic, readonly conflict: boolean) {
    super(diagnostic.message);
    this.name = "YamlEditError";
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
  getConfigYaml: (signal?: AbortSignal) => Promise<ConfigYaml>;
  saveConfigYaml: (source: string, revision: string) => Promise<{ revision: string }>;
  getBotConfig: (botId: string, signal?: AbortSignal) => Promise<ActiveBotConfig>;
  previewContext: (
    botId: string,
    payload: { group_id_text: string },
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
  async function request(
    path: string,
    init: RequestInit = {},
    acceptedErrors: readonly number[] = [],
  ): Promise<Response> {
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
      if (token === getToken()) onAuthChange("auth");
      throw new AuthRequiredError();
    }
    if (!response.ok && !acceptedErrors.includes(response.status)) {
      const text = await response.text();
      throw new Error(text || `请求失败（HTTP ${response.status}）`);
    }
    if (token === getToken()) onAuthChange("online");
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
    getConfigYaml: (signal) => getJson<ConfigYaml>("/api/config/yaml", { signal }),
    saveConfigYaml: async (source, revision) => {
      const response = await request("/api/config/yaml", {
        method: "PUT",
        body: JSON.stringify({ source, revision }),
      }, [409, 422]);
      if (!response.ok) {
        throw new YamlEditError(await response.json() as YamlDiagnostic, response.status === 409);
      }
      return (await response.json()) as { revision: string };
    },
    getBotConfig: (botId, signal) =>
      getJson<ActiveBotConfig>(`/api/bots/${encodeURIComponent(botId)}/config`, { signal }),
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
