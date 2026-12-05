import { Fragment, useCallback, useEffect, useRef, useState, type FormEvent, type KeyboardEvent } from "react";
import { ChevronsDownUp, ChevronsUpDown, Eye, ListOrdered, Maximize, Minimize, RefreshCw, Save, Search } from "lucide-react";
import { YamlEditError, type ApiClient } from "../api";
import { YamlEditor, type YamlEditorHandle } from "../components/YamlEditor";
import { YamlFieldReference } from "../components/YamlFieldReference";
import type { ActiveBotConfig, ConfigYaml, ModelPromptStage } from "../types";

interface ConfigViewProps {
  api: ApiClient;
  authNonce: number;
  visible: boolean;
  onOpenPreview: () => void;
  onError: (msg: string) => void;
}

const MODEL_ROLES = [
  ["chat", "主模型"],
  ["gate", "模型门控"],
  ["reaction", "表情反馈"],
  ["l4a", "压缩与提取"],
  ["l4b", "反馈归因"],
  ["l4c", "联想"],
  ["l4d", "记忆整理"],
  ["activity", "活动"],
] as const;

const PROMPT_LABELS: Record<ModelPromptStage, string> = {
  l1b: "L1-b 门控",
  l1c: "L1-c 表情反馈",
  l2: "L2 主模型",
  l4a: "L4-a 压缩与提取",
  l4b: "L4-b 反馈归因",
  l4c: "L4-c 联想",
  l4d: "L4-d 记忆整理",
};

interface EditorState extends ConfigYaml {
  savedSource: string;
  conflict: boolean;
}

export function ConfigView({ api, authNonce, visible, onOpenPreview, onError }: ConfigViewProps) {
  const [config, setConfig] = useState<ActiveBotConfig | null>();
  const [editor, setEditor] = useState<EditorState | null>(null);
  const [reading, setReading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [expanded, setExpanded] = useState(false);
  const [feedback, setFeedback] = useState<{ kind: "ok" | "error"; text: string } | null>(null);
  const yamlEditor = useRef<YamlEditorHandle>(null);
  const expandButton = useRef<HTMLButtonElement>(null);
  const dirty = editor !== null && editor.source !== editor.savedSource;
  const diagnostic = editor?.diagnostic;
  const busy = reading || saving;
  const systemRules = config?.system_rules;
  const previousRules = typeof systemRules === "string" ? systemRules : "";
  const stageRules = typeof systemRules === "object"
    ? (Object.keys(PROMPT_LABELS) as ModelPromptStage[]).filter((stage) => systemRules[stage]?.trim())
    : [];

  const refresh = useCallback(async (signal?: AbortSignal) => {
    const status = await api.getStatus(signal);
    const active = status.bots[0];
    const current = active ? await api.getBotConfig(active.bot_id, signal) : null;
    if (!signal?.aborted) setConfig(current);
  }, [api]);

  const readYaml = useCallback(async (preserveEdits: boolean, signal?: AbortSignal) => {
    setReading(true);
    setFeedback(null);
    try {
      const file = await api.getConfigYaml(signal);
      if (signal?.aborted) return;
      setEditor((current) => {
        if (preserveEdits && current && current.source !== current.savedSource) return current;
        return { ...file, savedSource: file.source, conflict: false };
      });
    } catch (err) {
      if (!signal?.aborted) setFeedback({ kind: "error", text: (err as Error).message });
    } finally {
      if (!signal?.aborted) setReading(false);
    }
  }, [api]);

  useEffect(() => {
    if (!visible) return;
    const controller = new AbortController();
    void readYaml(true, controller.signal);
    void refresh(controller.signal).catch((err: Error) => {
      if (!controller.signal.aborted) {
        setConfig(null);
        onError(err.message);
      }
    });
    return () => controller.abort();
  }, [authNonce, onError, readYaml, refresh, visible]);

  useEffect(() => {
    if (!visible || !expanded) return;
    const overflow = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    return () => { document.body.style.overflow = overflow; };
  }, [expanded, visible]);

  const save = async (event: FormEvent<HTMLFormElement>) => {
    if (event.defaultPrevented || event.target !== event.currentTarget) return;
    event.preventDefault();
    if (!editor || editor.conflict || busy) return;

    setSaving(true);
    setFeedback(null);
    let saved = false;
    try {
      const { revision } = await api.saveConfigYaml(editor.source, editor.revision);
      saved = true;
      setEditor({ ...editor, revision, savedSource: editor.source, diagnostic: null });
      await api.reloadProfiles();
      setFeedback({ kind: "ok", text: "YAML 已保存，Bot 配置已热重载。" });
      await refresh().catch((err: Error) => onError(err.message));
    } catch (err) {
      if (err instanceof YamlEditError) {
        setEditor({ ...editor, diagnostic: err.diagnostic, conflict: err.conflict });
      } else {
        const prefix = saved ? "YAML 已保存，热重载失败。 " : "";
        setFeedback({ kind: "error", text: prefix + (err as Error).message });
      }
    } finally {
      setSaving(false);
    }
  };

  const readFromDisk = () => {
    if (dirty && !window.confirm("从磁盘读取会丢弃当前未保存的改动。继续读取？")) return;
    void readYaml(false);
  };

  const jumpToDiagnostic = () => {
    if (diagnostic?.line) yamlEditor.current?.jumpTo(diagnostic.line, diagnostic.column ?? 1);
  };

  const handleEditorKeys = (event: KeyboardEvent<HTMLFormElement>) => {
    if (event.defaultPrevented) return;
    if (editor && (event.ctrlKey || event.metaKey) && !event.altKey && event.key.toLowerCase() === "f") {
      event.preventDefault();
      yamlEditor.current?.openSearch();
      return;
    }
    if (!expanded) return;
    if (event.key === "Escape") {
      event.preventDefault();
      setExpanded(false);
      expandButton.current?.focus({ preventScroll: true });
    } else if (event.key === "Tab") {
      const controls = Array.from(event.currentTarget.querySelectorAll<HTMLElement>(
        "button:not(:disabled), input:not(:disabled), summary, [contenteditable='true'], [tabindex]"
      )).filter((element) => element.tabIndex >= 0 && element.getClientRects().length);
      const first = controls[0];
      const last = controls.at(-1);
      if (event.shiftKey && event.target === first && last) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && event.target === last && first) {
        event.preventDefault();
        first.focus();
      }
    }
  };

  return (
    <section>
      <div className="view-header">
        <div>
          <h1>Bot 配置</h1>
          <p>
            直接编辑 <code className="config-path">{config?.source ?? "config/global.yaml"}</code>。
            Bot 预设、群白名单、门控和模型共用此文件。
          </p>
        </div>
      </div>

      <form
        className="panel panel-pad config-editor"
        data-expanded={expanded}
        role={expanded ? "dialog" : undefined}
        aria-modal={expanded || undefined}
        aria-labelledby="config-yaml-label"
        onKeyDown={handleEditorKeys}
        onSubmit={(event) => void save(event)}
      >
        <div className="config-heading">
          <h2 id="config-yaml-label">YAML 配置</h2>
          <div className="actions-row">
            <button type="button" onClick={() => yamlEditor.current?.openSearch()} disabled={!editor}>
              <Search size={14} aria-hidden="true" /> 搜索
            </button>
            <button type="button" onClick={() => yamlEditor.current?.openGoToLine()} disabled={!editor}>
              <ListOrdered size={14} aria-hidden="true" /> 跳到行
            </button>
            <button type="button" onClick={() => yamlEditor.current?.foldTopLevel()} disabled={!editor}>
              <ChevronsDownUp size={14} aria-hidden="true" /> 折叠顶层
            </button>
            <button type="button" onClick={() => yamlEditor.current?.unfoldAll()} disabled={!editor}>
              <ChevronsUpDown size={14} aria-hidden="true" /> 全部展开
            </button>
            <button type="button" onClick={readFromDisk} disabled={busy}>
              <RefreshCw size={14} aria-hidden="true" /> 从磁盘读取
            </button>
            <button ref={expandButton} type="button" onClick={() => setExpanded((value) => !value)}>
              {expanded ? <Minimize size={14} aria-hidden="true" /> : <Maximize size={14} aria-hidden="true" />}
              {expanded ? "退出全屏" : "全屏编辑"}
            </button>
          </div>
        </div>
        <p id="config-yaml-help" className="config-hint">
          用空格缩进。模型槽在 <code>llm_models</code> 下定义，密钥用 <code>{"${变量名}"}</code> 引用环境变量。
        </p>
        <YamlFieldReference />
        {editor ? (
          <YamlEditor
            ref={yamlEditor}
            readOnly={busy}
            invalid={Boolean(diagnostic && !editor.conflict)}
            describedBy={diagnostic ? "config-yaml-help config-yaml-diagnostic" : "config-yaml-help"}
            source={editor.source}
            onChange={(source) => {
              setEditor({ ...editor, source, diagnostic: editor.conflict ? editor.diagnostic : null });
              setFeedback(null);
            }}
          />
        ) : (
          <p className="empty-state" role="status">{reading ? "正在读取 YAML…" : "无法打开 YAML 文件。"}</p>
        )}
        {diagnostic && (
          <div className="alert-banner config-diagnostic" id="config-yaml-diagnostic" role="alert">
            <div>
              <strong>{editor.conflict ? "磁盘上的 YAML 已变更" : "YAML 校验未通过"}</strong>
              <pre>{diagnostic.message}</pre>
              {editor.conflict ? (
                <p>编辑内容已保留。复制要保留的改动，再从磁盘读取最新版本。</p>
              ) : diagnostic.line !== null ? (
                <p>检查标记位置附近的缩进、冒号、引号和括号。</p>
              ) : (
                <p>按提示检查字段层级、值类型和模型槽引用。</p>
              )}
            </div>
            {diagnostic.line !== null && (
              <button type="button" onClick={jumpToDiagnostic}>
                跳到第 {diagnostic.line} 行{diagnostic.column !== null && `，第 ${diagnostic.column} 列`}
              </button>
            )}
          </div>
        )}
        <div className="actions-row">
          <button type="submit" className="primary" disabled={!editor || editor.conflict || busy}>
            <Save size={14} aria-hidden="true" /> {saving ? "正在保存并热重载…" : "保存并热重载"}
          </button>
          <span className={`feedback-line ${feedback?.kind ?? ""}`} role={feedback?.kind === "error" ? "alert" : "status"}>
            {feedback?.text ?? (dirty ? "有未保存的改动" : "")}
          </span>
        </div>
      </form>

      {config ? (
        <div className="config-overview">
          <section className="panel panel-pad config-section" aria-labelledby="config-preset">
            <div className="config-heading">
              <h2 id="config-preset">当前预设</h2>
              <button type="button" onClick={onOpenPreview}>
                <Eye size={14} /> Context 预览
              </button>
            </div>
            <p>
              <strong>{config.nickname}</strong> · Bot {config.bot_id} · {config.prompt_style === "strict" ? "严格指令" : "群聊伙伴"}
              {config.preset && <> · <code>{config.preset}</code></>}
            </p>
            <p className="config-hint">
              修改 <code>bot.preset</code> 切换 Anya（<code>anya</code>）或严格测试 Bot（<code>strict</code>）。
            </p>
            {(stageRules.length > 0 || previousRules || config.persona_prompt || config.system_reminders?.l2) && (
              <details className="section-box">
                <summary>预设提示词</summary>
                <div className="section-box-body">
                  {previousRules && <p className="config-prompt">{previousRules}</p>}
                  {config.persona_prompt && <p className="config-prompt">{config.persona_prompt}</p>}
                  {typeof systemRules === "object" && stageRules.length > 0 && (
                    <dl className="config-facts">
                      {stageRules.map((stage) => (
                        <Fragment key={stage}>
                          <dt>{PROMPT_LABELS[stage]}</dt>
                          <dd className="config-prompt">{systemRules[stage]}</dd>
                        </Fragment>
                      ))}
                    </dl>
                  )}
                  {config.system_reminders?.l2 && <p className="config-prompt">{config.system_reminders.l2}</p>}
                </div>
              </details>
            )}
          </section>

          <section className="panel panel-pad config-section" aria-labelledby="config-gate">
            <h2 id="config-gate">群聊接入与门控</h2>
            <dl className="config-facts">
              <dt>允许接入的群</dt>
              <dd className="config-value">
                {config.allowed_group_ids.length ? config.allowed_group_ids.join("、") : "全部群（白名单为空）"}
              </dd>
              <dt>必回触发</dt>
              <dd>{config.trigger_names?.length ? `@ Bot 或命中触发词 ${config.trigger_names.join("、")}` : "@ Bot"}</dd>
              <dt>L1-b 模型门控</dt>
              <dd>{config.gate.enabled ? "普通群消息进入门控" : "已关闭"}</dd>
              <dt>等待 HTTP 响应头</dt>
              <dd>{config.gate.timeout_seconds} 秒{config.gate.response_headers_retries != null &&
                ` · 超时重试 ${config.gate.response_headers_retries} 次`}</dd>
              {config.gate.first_text_timeout_seconds != null && <>
                <dt>首段模型文本上限</dt>
                <dd>{config.gate.first_text_timeout_seconds} 秒 · 超时沉默</dd>
              </>}
              <dt>其他门控错误</dt>
              <dd>{config.gate.fail_open ? "放行" : "沉默"}</dd>
              {config.gate.decision_prompt && (
                <>
                  <dt>门控判断提示词</dt>
                  <dd className="config-prompt">{config.gate.decision_prompt}</dd>
                </>
              )}
              {config.reaction && (
                <>
                  <dt>L1-c 表情候选上下文</dt>
                  <dd>最近 {config.reaction.recent_messages_limit} 条 · 请求时限 {config.reaction.timeout_seconds} 秒</dd>
                </>
              )}
              {config.system_reminders?.l1c && (
                <>
                  <dt>表情反馈提示词</dt>
                  <dd className="config-prompt">{config.system_reminders.l1c}</dd>
                </>
              )}
            </dl>
          </section>

          <section className="panel config-models" aria-labelledby="config-models">
            <div className="panel-header">
              <h2 id="config-models">模型槽</h2>
              <code>llm_models</code>
            </div>
            <div className="table-wrap">
              <table>
                <thead>
                  <tr><th scope="col">模型槽</th><th scope="col">当前用途</th><th scope="col">服务商</th><th scope="col">协议</th><th scope="col">模型</th></tr>
                </thead>
                <tbody>
                  {config.model_slots.map((slot) => {
                    const roles = MODEL_ROLES.filter(([key]) => config.model_roles[key] === slot.slot);
                    return (
                      <tr key={slot.slot}>
                        <td className="mono">{slot.slot}</td>
                        <td>{roles.map(([, label]) => label).join(" / ") || "未绑定"}</td>
                        <td className="mono">{slot.provider}</td>
                        <td className="mono">{slot.format}</td>
                        <td className="mono">{slot.model}</td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </section>
        </div>
      ) : (
        <div className="panel empty-state" role="status">
          {config === undefined ? "正在读取生效配置…" : "暂无运行中的 Bot 配置。"}
        </div>
      )}
    </section>
  );
}
