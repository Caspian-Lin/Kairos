import { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Eye,
  FolderOpen,
  Network,
  GitBranch,
  History,
  PanelLeftClose,
  PanelLeftOpen,
  ScrollText,
  Server,
  SlidersHorizontal,
} from "lucide-react";
import { createApiClient, readLocalAdminSession, redeemLocalLoginFragment, writeLocalAdminSession } from "./api";
import type { ViewKey } from "./types";
import { ContextPreviewView } from "./views/ContextPreviewView";
import { ControlView } from "./views/ControlView";
import { MemoryView } from "./views/MemoryView";
import { LogsView } from "./views/LogsView";
import { HistoryView } from "./views/HistoryView";
import { TracesView } from "./views/TracesView";
import { WorkspaceView } from "./views/WorkspaceView";

const ConfigView = lazy(() => import("./views/ConfigView").then(({ ConfigView }) => ({ default: ConfigView })));
const localLogin = redeemLocalLoginFragment();

export function App() {
  const tokenRef = useRef(readLocalAdminSession());
  const [localLoginPending, setLocalLoginPending] = useState(localLogin !== null);
  const [tokenInput, setTokenInput] = useState("");
  const [authNonce, setAuthNonce] = useState(0);
  const [connState, setConnState] = useState<"connecting" | "online" | "auth">("connecting");
  const [globalError, setGlobalError] = useState("");
  const [view, setView] = useState<ViewKey>("traces");
  const [configVisited, setConfigVisited] = useState(false);
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);
  const [traceFocused, setTraceFocused] = useState(false);
  const focused = view === "traces" && traceFocused;

  const [selectedBot, setSelectedBot] = useState("");
  const [traceBotFilter, setTraceBotFilter] = useState("");
  const [traceFocus, setTraceFocus] = useState("");
  const [traceCount, setTraceCount] = useState<number>(0);

  const api = useMemo(
    () =>
      createApiClient(
        () => tokenRef.current,
        (state) => {
          if (state === "auth") {
            tokenRef.current = "";
            writeLocalAdminSession("");
          }
          setConnState(state);
          if (state === "online") setGlobalError("");
        }
      ),
    []
  );

  const handleError = useCallback((msg: string) => {
    setGlobalError(msg);
  }, []);

  useEffect(() => {
    if (localLogin === null) return;
    let mounted = true;
    void localLogin.then((token) => {
      if (!mounted) return;
      if (token) {
        tokenRef.current = token;
        writeLocalAdminSession(token);
      } else if (!tokenRef.current) {
        setGlobalError("本地登录链接已失效，请输入 Admin 访问令牌。");
      }
      setLocalLoginPending(false);
    });
    return () => { mounted = false; };
  }, []);

  useEffect(() => {
    if (view === "config") setConfigVisited(true);
  }, [view]);

  const handleAuthSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    tokenRef.current = tokenInput;
    writeLocalAdminSession("");
    setTokenInput("");
    setGlobalError("");
    setConnState("connecting");
    setAuthNonce((n) => n + 1);
  };

  const navItems: { key: ViewKey; label: string; icon: React.ReactNode; count?: number }[] = [
    { key: "traces", label: "消息流水线", icon: <GitBranch size={15} />, count: traceCount || undefined },
    { key: "logs", label: "实时日志", icon: <ScrollText size={15} /> },
    { key: "config", label: "Bot 配置", icon: <SlidersHorizontal size={15} /> },
    { key: "context", label: "Context 预览", icon: <Eye size={15} /> },
    { key: "history", label: "群消息历史", icon: <History size={15} /> },
    { key: "memory", label: "记忆图谱", icon: <Network size={15} /> },
    { key: "workspace", label: "沙箱工作区", icon: <FolderOpen size={15} /> },
    { key: "control", label: "运行控制", icon: <Server size={15} /> },
  ];

  const connLabel =
    connState === "online"
      ? "本地服务在线"
      : connState === "auth"
      ? "等待令牌认证"
      : "连接中";

  return (
    <>
      {!focused && <header className="topbar">
        <div className="brand">
          <button
            className="ghost sidebar-toggle"
            type="button"
            aria-label={sidebarCollapsed ? "展开主侧栏" : "收起主侧栏"}
            aria-expanded={!sidebarCollapsed}
            aria-controls="admin-sidebar"
            title={sidebarCollapsed ? "展开主侧栏" : "收起主侧栏"}
            onClick={() => setSidebarCollapsed((collapsed) => !collapsed)}
          >
            {sidebarCollapsed ? <PanelLeftOpen size={18} /> : <PanelLeftClose size={18} />}
          </button>
          <span className="brand-mark" aria-hidden="true">
            K
          </span>
          <span>Kairos 管理台</span>
        </div>
        <div className="topbar-right">
          <span className="conn-pill" data-state={connState} role="status">
            <span className="conn-dot" />
            {connLabel}
          </span>
        </div>
      </header>}

      <div className="shell" data-sidebar-collapsed={sidebarCollapsed} data-focused={focused}>
        {!focused && <nav id="admin-sidebar" className="sidebar" aria-label="管理功能">
          {navItems.map((item) => (
            <button
              key={item.key}
              type="button"
              className="nav-btn"
              aria-label={item.label}
              aria-pressed={view === item.key}
              title={sidebarCollapsed ? item.label : undefined}
              onClick={() => {
                setGlobalError("");
                setView(item.key);
              }}
            >
              {item.icon}
              <span className="nav-label">{item.label}</span>
              {item.count !== undefined && <span className="nav-count tabular">{item.count}</span>}
            </button>
          ))}
        </nav>}

        <main className="main-area">
          {connState === "auth" && (
            <form className="auth-bar" onSubmit={handleAuthSubmit}>
              <label className="field">
                <span>Admin 访问令牌</span>
                <input
                  type="password"
                  autoComplete="current-password"
                  required
                  value={tokenInput}
                  onChange={(e) => setTokenInput(e.target.value)}
                  placeholder="输入 KAIROS_ADMIN_ACCESS_TOKEN 的值"
                />
              </label>
              <button type="submit" className="primary">
                认证并连接
              </button>
            </form>
          )}

          {globalError && (
            <div className="alert-banner" role="alert">
              <span>{globalError}</span>
              <button type="button" className="ghost" onClick={() => setGlobalError("")}>
                关闭
              </button>
            </div>
          )}

          {!localLoginPending && view === "traces" && (
            <TracesView
              api={api}
              authNonce={authNonce}
              initialBotFilter={traceBotFilter}
              initialTraceId={traceFocus}
              focused={focused}
              onFocusChange={setTraceFocused}
              onError={handleError}
              onCountChange={setTraceCount}
            />
          )}

          {!localLoginPending && view === "logs" && (
            <LogsView
              api={api}
              authNonce={authNonce}
              onOpenTrace={(traceId, botId) => {
                setTraceFocus(traceId);
                setTraceBotFilter(botId);
                setView("traces");
              }}
              onError={handleError}
            />
          )}

          {!localLoginPending && (view === "config" || configVisited) && (
            <div hidden={view !== "config"}>
              <Suspense fallback={<div className="panel empty-state" role="status">正在加载配置页…</div>}>
                <ConfigView
                  api={api}
                  authNonce={authNonce}
                  visible={view === "config"}
                  onOpenPreview={() => setView("context")}
                  onError={handleError}
                />
              </Suspense>
            </div>
          )}

          {!localLoginPending && view === "context" && (
            <ContextPreviewView
              api={api}
              authNonce={authNonce}
              selectedBot={selectedBot}
              onSelectBot={setSelectedBot}
              onError={handleError}
            />
          )}

          {!localLoginPending && view === "memory" && (
            <MemoryView api={api} authNonce={authNonce} selectedBot={selectedBot}
              onSelectBot={setSelectedBot} onError={handleError} />
          )}

          {!localLoginPending && view === "history" && (
            <HistoryView api={api} authNonce={authNonce} selectedBot={selectedBot}
              onSelectBot={setSelectedBot} />
          )}

          {!localLoginPending && view === "workspace" && (
            <WorkspaceView
              api={api}
              authNonce={authNonce}
              selectedBot={selectedBot}
              onSelectBot={setSelectedBot}
              onError={handleError}
            />
          )}

          {!localLoginPending && view === "control" && (
            <ControlView
              api={api}
              authNonce={authNonce}
              onJumpConfig={(id) => {
                setSelectedBot(id);
                setView("config");
              }}
              onJumpTraces={(id) => {
                setTraceFocus("");
                setTraceBotFilter(id);
                setView("traces");
              }}
              onError={handleError}
            />
          )}
        </main>
      </div>
    </>
  );
}
