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
          <h3 id="yaml-bot-fields">Bot 预设</h3>
          <dl>
            <dt><code>bot.preset</code></dt>
            <dd><code>anya</code> 群聊伙伴，<code>strict</code> 严格测试 Bot。</dd>
            <dt><code>bot.self_id</code>、<code>bot.allowed_groups</code></dt>
            <dd>两种预设共用一个 QQ 账号和群白名单。<code>[]</code> 允许所有群。</dd>
            <dt><code>bot.&lt;预设&gt;.persona_prompt</code></dt>
            <dd>该预设的共享人设。可用 <code>|-</code> 编写多行，留空或省略时为空。</dd>
          </dl>
        </section>

        <section aria-labelledby="yaml-stage-fields">
          <h3 id="yaml-stage-fields">流水线配置</h3>
          <p>以下配置块位于 <code>bot.&lt;预设&gt;</code> 下。点击行号旁的箭头，可折叠配置及其下方的注释。</p>
          <dl>
            <dt><code>l0</code>、<code>l1a</code></dt>
            <dd>动态合并窗口与群聊触发。<code>l1a.trigger_names</code> 中的触发词和 @ Bot 可直达主模型。</dd>
            <dt><code>l1b</code>、<code>l1c</code>、<code>l2</code></dt>
            <dd>依次配置模型门控、表情反馈和主回复。各阶段的 <code>reminder</code> 可用 <code>|-</code> 编写多行，留空或省略时无尾注。</dd>
            <dt><code>l3</code></dt>
            <dd>按新增消息条数判断直接发送、引用回复或丢弃过期回复。</dd>
            <dt><code>l4a</code>、<code>l4b</code>、<code>l4c</code>、<code>l4d</code></dt>
            <dd>配置压缩、反馈归因、联想和记忆整理。<code>l4d.mode</code> 支持 <code>off</code>、<code>dry_run</code> 和 <code>active</code>。</dd>
            <dt><code>system_rules</code></dt>
            <dd>在 <code>l1b</code>、<code>l1c</code>、<code>l2</code> 和各 L4 阶段内分别填写系统规则正文。留空或省略时不生成区块。</dd>
            <dt><code>m0</code>、<code>m1</code>、<code>m2</code></dt>
            <dd>配置最近消息缓冲、工作记忆和长期召回。<code>m1</code> 中设置条数、便签长度和有效期。</dd>
          </dl>
        </section>

        <section aria-labelledby="yaml-model-fields">
          <h3 id="yaml-model-fields">模型槽</h3>
          <p>在 <code>llm_models</code> 下定义模型槽，阶段内的 <code>model</code> 填写对应的槽名。</p>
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
