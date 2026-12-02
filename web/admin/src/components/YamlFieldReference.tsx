const OPENAI_FORMATS = ["openai_chat_completions", "openai_responses"];

const PROVIDER_FORMATS = [
  { label: "OpenAI", provider: "openai", formats: OPENAI_FORMATS },
  { label: "OpenAI 兼容服务", provider: "openai_compatible", formats: OPENAI_FORMATS },
  { label: "Anthropic", provider: "anthropic", formats: ["anthropic_messages"] },
  {
    label: "OpenCode Go",
    provider: "opencode_go",
    formats: [...OPENAI_FORMATS, "anthropic_messages", "gemini_generate_content"],
  },
  { label: "Google AI Studio", provider: "google_ai_studio", formats: ["gemini_generate_content"] },
];

export function YamlFieldReference() {
  return (
    <details className="section-box">
      <summary>YAML 字段与选项</summary>
      <div className="section-box-body yaml-field-reference">
        <section aria-labelledby="yaml-bot-fields">
          <h3 id="yaml-bot-fields">Bot 与群触发</h3>
          <dl>
            <dt><code>bot.preset</code></dt>
            <dd><code>anya</code> 群聊伙伴，<code>strict</code> 严格测试 Bot。</dd>
            <dt><code>bot.self_id</code>、<code>bot.allowed_groups</code></dt>
            <dd>两种预设共用一个 QQ 账号和群白名单。空白名单允许所有群。</dd>
            <dt><code>bot.&lt;预设&gt;.trigger_names</code></dt>
            <dd>触发词列表。命中任一触发词或 @ Bot 时，直接要求主模型回复。</dd>
            <dt><code>bot.&lt;预设&gt;.system_reminders</code></dt>
            <dd>
              <code>l1b</code> 覆盖门控判断提示，<code>l1c</code> 给表情映射追加指示，
              <code>l2</code> 配置主模型的尾注。省略或填 <code>null</code> 使用默认配置，
              空字符串省略尾注块。尾注独立于记忆开关。
            </dd>
          </dl>
        </section>

        <section aria-labelledby="yaml-gate-fields">
          <h3 id="yaml-gate-fields">门控与表情反馈</h3>
          <dl>
            <dt><code>bot.&lt;预设&gt;.gate_model_key</code></dt>
            <dd>指定 L1-b 模型槽名。省略时优先使用 <code>gate</code> 槽，其次使用主模型槽。</dd>
            <dt><code>bot.&lt;预设&gt;.reaction_model_key</code></dt>
            <dd>指定 L1-c 模型槽名，用于选择反馈的目标消息与表情。省略时使用门控模型槽。</dd>
            <dt><code>bot.&lt;预设&gt;.gate.decision_prompt</code></dt>
            <dd>L1-b 的默认判断提示词，一次决定是否发言及至多两个表情意图。</dd>
            <dt><code>bot.&lt;预设&gt;.gate.fail_open</code></dt>
            <dd><code>false</code> 表示门控失败时沉默，<code>true</code> 表示失败时放行。</dd>
            <dt><code>gate.timeout_seconds</code>、<code>gate.pass_reason_to_main</code></dt>
            <dd>限制单次门控时间，控制是否把 L1-b 判定理由传给主模型。</dd>
            <dt><code>coalesce</code>、<code>emoji_catalog</code></dt>
            <dd>调整三档合并窗口及 RPM 抬档、暂缓阈值，设置 QFace 索引和候选刷新。</dd>
            <dt><code>memory.dreaming_hour_local</code>、<code>memory.dreaming_mode</code></dt>
            <dd>设置记忆整理的本地时点，默认 4 点。模式支持关闭、试运行和执行。</dd>
          </dl>
        </section>

        <section aria-labelledby="yaml-model-fields">
          <h3 id="yaml-model-fields">模型槽</h3>
          <p>在 <code>llm_models</code> 下用名称定义模型。<code>chat_model_key</code>、<code>gate_model_key</code> 和 <code>reaction_model_key</code> 引用这些名称。</p>
          <div className="table-wrap panel" tabIndex={0} aria-label="服务商与可用 API 格式">
            <table>
              <thead>
                <tr>
                  <th scope="col">服务商</th>
                  <th scope="col"><code>provider</code></th>
                  <th scope="col">可用 <code>api_format</code></th>
                </tr>
              </thead>
              <tbody>
                {PROVIDER_FORMATS.map(({ label, provider, formats }) => (
                  <tr key={provider}>
                    <th scope="row">{label}</th>
                    <td><code>{provider}</code></td>
                    <td className="yaml-format-options">
                      {formats.map((format) => <code key={format}>{format}</code>)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <dl>
            <dt><code>model</code>、<code>api_key</code>、<code>base_url</code></dt>
            <dd>填写服务商模型 ID 和密钥引用。<code>openai_compatible</code> 还需填写 API 基础地址。</dd>
            <dt><code>thinking_level</code></dt>
            <dd>仅供 <code>gemini_generate_content</code> 使用。<code>minimal</code> 最少，<code>low</code> 低，<code>medium</code> 中，<code>high</code> 高。</dd>
            <dt><code>stream</code></dt>
            <dd>流式模型请求，可测量首段文本到达和生成耗时。Google AI Studio 默认开启，其他服务默认关闭。</dd>
          </dl>
        </section>

        <section aria-labelledby="yaml-log-fields">
          <h3 id="yaml-log-fields">日志</h3>
          <dl>
            <dt><code>logging.level</code></dt>
            <dd><code>DEBUG</code> 调试，<code>INFO</code> 常规，<code>WARNING</code> 警告，<code>ERROR</code> 错误，<code>CRITICAL</code> 严重。<code>NOTSET</code> 为未设置，<code>WARN</code> 和 <code>FATAL</code> 是别名。</dd>
            <dt><code>logging.json_format</code></dt>
            <dd><code>true</code> 输出 JSON，<code>false</code> 输出文本。</dd>
          </dl>
        </section>
      </div>
    </details>
  );
}
