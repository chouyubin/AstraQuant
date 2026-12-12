const e=`<!doctype html>
<html lang="zh-CN" data-theme="light">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <script src="/js/pages/account-settings-entry.js"><\/script>
  <title>QuantVista · 设置</title>
  <link rel="stylesheet" href="/design-system/tokens.css">
  <link rel="stylesheet" href="/design-system/light.css">
  <link rel="stylesheet" href="/design-system/dark.css">
  <link rel="stylesheet" href="/design-system/base.css">
  <link rel="stylesheet" href="/design-system/components.css">
</head>
<body data-page="settings" class="ops-page">
  <a href="#main-content" class="skip-link">跳转到主内容</a>
  <div class="shell">
    <aside class="sidebar" aria-label="主导航">
      <div class="brand"><span class="brand-mark" aria-hidden="true">Q</span><div>QuantVista<small>PAPER</small></div></div>
      <p class="product-note">AI 投研与模拟交易</p>
      <nav aria-label="主菜单"><ul class="nav-list" id="main-nav"></ul></nav>
      <div class="sidebar-bottom"><span class="safe-dot" aria-hidden="true"></span><div><b>安全模拟环境</b><small>Paper / Shadow · 无真实提交</small></div></div>
    </aside>
    <main id="main-content" class="main">
      <header class="topbar">
        <div><div class="crumb">QUANTVISTA <span>/</span> SETTINGS</div><h1 id="settings-view-title">设置</h1></div>
        <div class="top-actions">
          <button id="theme-toggle" class="btn btn-ghost icon-btn" aria-label="切换深色/亮色主题" type="button">◐</button>
          <button id="refresh-workbench" class="btn" type="button">刷新状态</button>
        </div>
      </header>
      <div class="settings-account-strip">
        <p class="field-hint">当前账户：<strong id="current-account-label" role="status">正在识别账户…</strong> · <a href="/accounts.html">切换账户</a></p>
        <p id="settings-account-run-readiness" class="field-hint" role="status">运行条件：待核对</p>
      </div>
      <nav class="settings-focus-tabs" id="settings-focus-tabs" role="tablist" aria-label="设置分组">
        <button type="button" class="btn btn-sm" role="tab" data-settings-tab="models" aria-selected="true">模型与连接</button>
        <button type="button" class="btn btn-sm" role="tab" data-settings-tab="market" aria-selected="false">行情来源</button>
        <button type="button" class="btn btn-sm" role="tab" data-settings-tab="weixin" aria-selected="false">微信联动</button>
        <button type="button" class="btn btn-sm" role="tab" data-settings-tab="preferences" aria-selected="false">系统偏好</button>
        <button type="button" class="btn btn-sm" role="tab" data-settings-tab="advanced" aria-selected="false">高级运维与备份</button>
        <button type="button" class="btn btn-sm" role="tab" data-settings-tab="all" aria-selected="false">全部展开</button>
        <a class="btn btn-sm btn-primary settings-focus-cta" href="/app/?mode=paper#/home">返回工作台 · 多 Agent 与自动盯盘 ›</a>
      </nav>
      <div class="stack-4" id="settings-sections" data-active-settings-tab="models">
        <section class="card stack-3" aria-labelledby="personal-weixin-title" id="personal-weixin">
          <div class="card-header">
            <h3 id="personal-weixin-title" class="card-title">个人微信</h3>
          </div>
          <p class="field-hint">扫码连接个人微信后，可在微信私聊直接发送「看看我的自选和持仓」并接收通知。首次使用需要联网，QuantVista 会自动下载所需组件并启动专用本机网关。</p>
          <p id="personal-weixin-state" role="status">正在读取连接状态。</p>
          <p id="personal-weixin-pairing" class="field-hint" hidden>短时绑定命令：<code id="personal-weixin-pairing-command"></code></p>
          <p id="personal-weixin-delivery" class="field-hint" role="status" hidden></p>
          <label class="check"><input id="personal-weixin-notifications" type="checkbox" disabled aria-describedby="personal-weixin-notifications-hint">接收微信通知</label>
          <p class="field-hint" id="personal-weixin-notifications-hint">保存关闭设置会清空待发通知队列。重新开启后只发送之后的新通知。</p>
          <div class="button-row">
            <button id="personal-weixin-qr-start" class="btn btn-primary" type="button" aria-controls="personal-weixin-qr-panel" aria-expanded="false" disabled>生成绑定二维码</button>
            <button id="personal-weixin-pair-again" class="btn" type="button" hidden disabled>生成新绑定码</button>
            <button id="personal-weixin-save" class="btn" type="button" hidden disabled>保存通知设置</button>
            <button id="personal-weixin-test-notification" class="btn" type="button">发送一条测试通知</button>
            <button id="personal-weixin-disable" class="btn" type="button" hidden disabled>撤销微信连接</button>
            <button id="personal-weixin-refresh" class="btn" type="button">刷新微信状态</button>
          </div>
          <div id="personal-weixin-qr-panel" class="stack-2" hidden>
            <p id="personal-weixin-qr-state" role="status"></p>
            <img id="personal-weixin-qr-image" alt="微信登录二维码，请使用手机微信扫一扫" width="240" height="240" hidden>
            <form id="personal-weixin-qr-form" class="stack-2" hidden>
              <label>手机微信显示的数字验证码
                <input id="personal-weixin-qr-code" class="input" type="text" inputmode="numeric" autocomplete="one-time-code" pattern="[0-9]{1,16}" maxlength="16" required>
              </label>
              <div class="button-row"><button id="personal-weixin-qr-verify" class="btn" type="submit">提交验证码</button></div>
            </form>
            <div class="button-row"><button id="personal-weixin-qr-cancel" class="btn" type="button">取消扫码</button></div>
          </div>
          <p class="field-hint"><span id="sandbox-cloud-weixin-status">正在读取沙盒云模型授权。</span> <a href="/settings.html?advanced=1#sandbox-cloud-grants">管理云模型授权</a></p>
          <p id="personal-weixin-test-status" class="field-hint" role="status"></p>
          <p id="personal-weixin-error" class="field-hint" role="status"></p>
          <details id="personal-weixin-legacy" class="stack-2" hidden>
            <summary>已有网关连接的高级选项</summary>
            <p class="field-hint"><a href="/api/personal-weixin/connector.zip" download="quantvista-weixin.zip">下载连接插件</a>。已接入微信的自有网关可以继续使用原连接文件和绑定命令。</p>
            <p id="personal-weixin-path" class="field-hint" hidden>连接文件路径：<code id="personal-weixin-connection-file"></code></p>
            <button id="personal-weixin-enable" class="btn" type="button" disabled>生成新绑定码</button>
          </details>
        </section>
        <section class="card model-setup" aria-labelledby="model-config-title">
          <div class="card-header"><div><span class="eyebrow">模型配置</span><h3 id="model-config-title" class="card-title">研究服务预设</h3></div>
            <span id="model-config-badge" class="pill pill-neutral">读取中</span></div>
          <p class="field-hint">选择提供方和默认模型。凭据保存在本机受保护存储。</p>
          <div class="button-row"><a class="btn btn-sm" href="/app/?mode=paper#/sandbox-roles">配置本地沙盒五角色模型</a></div>
          <fieldset class="stack-2" id="sandbox-cloud-grants"><legend>云端模型与沙盒</legend>
            <label>已配置云模型 <select class="select" id="sandbox-cloud-model"></select></label>
            <label><input type="checkbox" id="sandbox-cloud-enabled">允许此模型读取沙盒脱敏上下文（桌面与已绑定微信共享）</label>
            <button type="button" class="btn" id="sandbox-cloud-save" disabled>保存授权</button>
            <p role="status" id="sandbox-cloud-status"></p>
            <ul id="sandbox-cloud-grant-list" aria-label="已授权模型"></ul>
          </fieldset>
          <p id="model-current" class="field-hint" aria-live="polite">正在读取已保存模型。</p>
          <details class="model-validation ops-model-validation" id="model-connection-checks" open>
            <summary>验证连接与模型能力</summary>
            <p id="model-data-status" class="field-hint" aria-live="polite">正在读取配置快照。连接验证以本页测试回执为准。</p>
            <div class="ops-heading">
              <div class="button-row"><button type="button" class="btn btn-primary" id="test-model">连接测试</button><button type="button" class="btn" id="infer-model">真实推理测试</button></div>
              <a href="/app/?mode=paper#/home" class="btn btn-sm">返回工作台核对发送档位</a>
            </div>
            <p id="model-connection-status" role="status" aria-live="polite"></p>
            <p id="model-inference-status" role="status" aria-live="polite"></p>
            <div class="ops-model-capabilities">
              <div class="ops-model-identity"><strong>当前模型的思考深度</strong><span id="model-reasoning-model">待核对</span></div>
              <p id="model-reasoning-overview" class="field-hint" aria-live="polite">等待模型目录或连接测试。</p>
            </div>
          </details>
          <details class="advanced-config" id="model-service-editor"><summary>编辑模型服务</summary>
          <p id="model-config-loading" class="field-hint" role="status">正在读取已保存的模型设置。若一直未完成，请刷新本页。</p>
          <form id="model-form" class="stack-3" inert>
            <div class="model-setup-main">
              <div class="field"><label for="model-service">模型提供方</label><select id="model-service" class="select">
                <option value="unconfigured" selected>暂不配置</option>
                <optgroup label="本地">
                  <option value="lm-studio">LM Studio</option>
                  <option value="ollama">Ollama</option>
                  <option value="llama-cpp">llama.cpp</option>
                  <option value="local-openai">其他本地 OpenAI 兼容服务</option>
                </optgroup>
                <optgroup label="云端与兼容服务"><option value="openai">OpenAI</option>
                  <option value="deepseek">DeepSeek</option>
                  <option value="qwen">通义千问（中国内地）</option>
                  <option value="kimi">Kimi</option>
                  <option value="zhipu">智谱 GLM</option>
                  <option value="minimax">MiniMax</option>
                  <option value="mimo">小米 MiMo（按量）</option>
                  <option value="mimo-token-plan">小米 MiMo（Token Plan 中国区）</option>
                <option value="custom-openai">自定义 OpenAI 兼容</option>
                <option value="anthropic">Anthropic Claude</option><option value="google-gemini">Google Gemini</option>
                </optgroup><optgroup label="演示"><option value="offline-demo">离线演示（不调用 LLM）</option></optgroup>
              </select></div>
              <div class="field">
                <label for="model-model-choice" class="model-directory-label">默认模型</label><div class="model-directory-controls"><select id="model-model-choice" class="select"><option value="">先探测模型目录</option></select><button type="button" class="btn btn-ghost" id="fetch-models">读取模型列表</button></div>
                <details class="advanced-config" id="model-manual-id"><summary>手动输入模型 ID</summary>
                  <label for="model-quick-model">模型 ID</label><input id="model-quick-model" class="input" required placeholder="例如服务目录中的模型 ID">
                </details>
                <p id="model-list-status" class="field-hint" aria-live="polite">可以读取提供方的模型列表，也可以手动填写模型 ID。</p>
                <details class="advanced-config" id="model-capacity-details"><summary>模型容量详情</summary>
                <p id="model-context-status" class="field-hint" aria-live="polite">读取已保存配置后自动探测模型上下文；服务未报告时显示未知。</p>
                <button type="button" class="btn btn-ghost" id="model-apply-directory-capacity">应用目录报告的输入 Token 上限</button>
                </details>
              </div>
              <details class="advanced-config" id="model-address-options"><summary>服务地址</summary><div class="field model-address-field"><label for="model-base-url">服务地址</label><div id="model-address-summary" class="model-address-summary"></div>
                <button type="button" class="btn btn-ghost model-address-edit" id="model-edit-address">修改地址</button>
                <input id="model-base-url" class="input" type="url" required placeholder="https://…/v1" hidden>
              </div></details>
              <details class="advanced-config" id="model-key-field">
                <summary id="model-key-disclosure">可选本机认证</summary>
                <div class="field"><label for="model-api-key">API Key</label><input id="model-api-key" class="input" type="password" autocomplete="new-password" placeholder="仅新建或更换时填写；不会回显"></div>
              </details>
            </div>
            <details class="advanced-config model-team-roles" aria-labelledby="team-model-config-title"><summary>正式研究团队 · 分角色与备用模型</summary>
              <div class="card-header"><div><span class="eyebrow">团队研究</span><h4 id="team-model-config-title" class="card-title">五角色模型路由</h4></div></div>
              <p class="field-hint">各角色默认继承上方服务、端点、协议、凭据引用和默认模型；需要时单独覆盖。备用按列表顺序使用，必须属于同一角色。这里只保存非秘密引用，不填写 API Key；保存不会探测服务、授予调用资格或启动研究。</p>
              <div class="grid-2" id="model-fallback-policy">
                <div class="field"><label for="model-fallback-mode">自动备用模式</label><select id="model-fallback-mode" class="select"><option value="AUTO">自动选择（可使用更贵模型）</option><option value="RESTRICTED">限制名单与价格</option></select></div>
                <div class="field"><label for="model-fallback-price-cap">最高单价（美元／百万 Token）</label><input id="model-fallback-price-cap" class="input" type="number" min="0" max="1000000" step="0.000001" placeholder="留空不设价格上限"></div>
                <div class="field" style="grid-column:1/-1"><label for="model-fallback-allowlist">限制模式允许的模型 ID（每行一个）</label><textarea id="model-fallback-allowlist" class="input" rows="3" maxlength="8192" placeholder="仅限制模式使用"></textarea></div>
                <p class="field-hint" style="grid-column:1/-1">自动模式允许授权服务目录中的未知价格模型，价格会标为“未知”。限制模式要求模型在名单内；若设置价格上限，未知价格不视为满足。已配置路由的手填单价标为估算。</p>
              </div>
              <div id="team-model-role-list" class="stack-3" aria-live="polite"><p class="empty-state">正在读取角色路由。</p></div>
              <p id="team-model-config-status" class="field-hint" aria-live="polite">模型调用能力：NOT_READY（配置保存不代表调用资格）。</p>
            </details>
            <details class="advanced-config model-advanced" id="model-advanced">
              <summary>高级设置<span id="model-advanced-summary" class="model-advanced-summary"></span></summary>
              <div class="grid-2" style="margin-top:var(--space-3);">
                <div class="field"><label for="model-display-name">配置名称</label><input id="model-display-name" class="input" maxlength="256" placeholder="我的模型服务"></div>
                <div class="field"><label for="model-api-key-ref">API Key 引用</label><input id="model-api-key-ref" class="input" value="AQN_MODEL_API_KEY" required></div>
                <div class="field model-deep-toggle"><label class="check"><input id="model-separate-deep" type="checkbox">深度研究使用单独模型</label><span class="field-hint">旧配置中不同的深度模型会自动保留。</span></div>
                <div class="field" id="model-deep-field" hidden><label for="model-deep-model">深度研究模型</label><input id="model-deep-model" class="input" placeholder="留空时跟随默认模型"></div>
                <div class="field"><label for="model-protocol">协议</label><select id="model-protocol" class="select"><option value="openai-chat-completions">OpenAI Chat Completions</option><option value="openai-responses">OpenAI Responses</option><option value="anthropic-messages">Anthropic Messages</option><option value="google-gemini-generate-content">Gemini GenerateContent</option></select></div>
                <div class="field"><label for="model-deployment">部署方式</label><select id="model-deployment" class="select"><option value="USER_CONFIGURED_LOCAL">本地／局域网</option><option value="USER_CONFIGURED_REMOTE">云端 HTTPS</option></select></div>
                <div class="field"><label for="model-reasoning">思考深度</label><select id="model-reasoning" class="select" disabled><option value="">服务默认</option></select><p id="model-reasoning-status" class="field-hint" role="status" aria-live="polite"></p>
                  <p id="model-reasoning-retained" class="field-hint" hidden></p><button id="model-reasoning-reset" class="btn btn-sm" type="button" hidden>清除已保留档位</button></div>
                <div class="field"><label for="model-reasoning-mode">协议思考模式</label><select id="model-reasoning-mode" class="select" disabled><option value="">服务默认</option></select><p class="field-hint">仅列出该模型已报告的开关或关闭模式。选择协议模式会替代思考深度。</p></div>
                <div class="field"><label for="model-timeout">超时（秒）</label><input id="model-timeout" class="input" type="number" min="1" max="180" step="1" value="30"></div>
                <div class="field"><label for="model-retries">重试次数</label><input id="model-retries" class="input" type="number" min="0" max="3" step="1" value="0"></div>
                <div class="field"><label for="model-context-tokens">上下文／输入 Token 上限</label><input id="model-context-tokens" class="input" type="number" min="1" max="10000000000" step="1" placeholder="未知时留空"></div>
                <div class="field"><label for="model-output">输出 Token 上限</label><input id="model-output" class="input" type="number" min="1" value="512"></div>
                <p class="field-hint">Paper 有界请求最多发送 64,000 输入字节、512 输出 Token 和 2 MiB 响应；超时沿用上方设置，并发固定为 1。没有本地 tokenizer 时不会把字节换算成 Token，目录值和手填值只作容量声明，不等于审计资格。</p>
                <input id="model-input-bytes" type="hidden" value="64000">
              </div>
            </details>
            <div class="model-save-row"><label class="check"><input id="model-enabled" type="checkbox">启用为新研究任务模型</label>
              <button type="submit" class="btn btn-primary" id="save-model">保存配置</button>
              <button type="button" class="btn" id="reload-model">读取已保存配置并放弃草稿</button></div>
            <p id="model-paper-binding" class="field-hint" aria-live="polite">严格 Paper 账户的执行模型正在核对。若新服务或模型与账户绑定路线不一致，下次启动前需重新装配账户。</p>
          </form>
          <p id="model-save-status" class="field-hint" aria-live="polite"></p>
          </details>
          <details class="advanced-config" id="named-model-services">
            <summary>个人对话连接</summary>
            <p class="field-hint">为首页普通问答保存独立的服务。保留上方默认研究模型和调度配置。保存连接不会请求模型服务。</p>
            <p id="named-model-status" class="field-hint" role="status"></p>
            <form id="named-model-form" class="stack-3" inert>
              <label for="named-model-service">已保存的连接</label>
              <select id="named-model-service" class="select"><option value="">新建连接</option></select>
              <label for="named-model-name">连接名称</label>
              <input id="named-model-name" class="input" maxlength="80" required>
              <label for="named-model-preset">提供商预设</label>
              <select id="named-model-preset" class="select"><option value="">自定义兼容连接</option></select>
              <label for="named-model-url">服务地址</label>
              <input id="named-model-url" class="input" type="url" required>
              <label for="named-model-protocol">协议</label>
              <select id="named-model-protocol" class="select"></select>
              <label for="named-model-id">模型 ID</label>
              <input id="named-model-id" class="input" maxlength="512" required>
              <details class="advanced-config"><summary>第二模型与凭据</summary>
                <label for="named-model-deep">第二模型 ID（选填）</label>
                <input id="named-model-deep" class="input" maxlength="512">
                <label for="named-model-key">API Key（本机服务可留空）</label>
                <input id="named-model-key" class="input" type="password" autocomplete="new-password" maxlength="1024">
                <p id="named-model-key-status" class="field-hint"></p>
                <label class="check"><input id="named-model-clear-key" type="checkbox">清除已保存的 Key</label>
              </details>
              <label class="check"><input id="named-model-enabled" type="checkbox" checked>在普通对话中可选</label>
              <div class="button-row">
                <button type="submit" id="save-named-model" class="btn btn-primary" disabled>保存个人对话连接</button>
                <button type="button" id="test-named-model" class="btn" disabled>连接测试</button>
              </div>
              <p id="named-model-reasoning-status" class="field-hint" role="status" aria-live="polite"></p>

            </form>
          </details>
        </section>
        <section class="card data-source-settings" aria-labelledby="data-source-title">
          <div class="card-header">
            <div><span class="eyebrow">行情与研究数据</span><h3 id="data-source-title" class="card-title">行情来源</h3></div>
            <span id="data-source-badge" class="pill pill-neutral">读取中</span>
          </div>
          <p id="data-source-current" class="field-hint" aria-live="polite">正在读取当前账户来源。</p>
          <section id="data-source-priority-card" class="data-source-priority-card" aria-label="各周期行情数据源优先级">
            <div class="priority-head">
              <strong>各周期数据源路由与故障转移顺序</strong>
              <span id="data-source-priority-pingan-badge" class="pill pill-neutral">检查中</span>
            </div>
            <dl class="priority-grid">
              <div><dt>日线 / 周线 / 月线</dt><dd id="priority-daily-chain">—</dd></div>
              <div><dt>实时快照与主力资金</dt><dd id="priority-realtime-overlay">—</dd></div>
              <div><dt>分时与分钟盘（1m/5m/15m/30m/60m）</dt><dd id="priority-minute-chain">—</dd></div>
            </dl>
            <div class="priority-minute-controls">
              <label for="minute-source-order-select">分钟盘故障转移顺序</label>
              <div class="button-row">
                <select id="minute-source-order-select" class="select">
                  <option value="AKSHARE,EFINANCE,TENCENT_MINUTE">AKShare（新浪）→ 东财 → 腾讯分钟（推荐默认）</option>
                  <option value="TENCENT_MINUTE,AKSHARE,EFINANCE">腾讯分钟 → AKShare（新浪）→ 东财</option>
                  <option value="EFINANCE,AKSHARE,TENCENT_MINUTE">东财 → AKShare（新浪）→ 腾讯分钟</option>
                </select>
                <button type="button" class="btn btn-sm btn-primary" id="save-minute-source-order">保存分钟源顺序</button>
              </div>
              <p id="minute-source-order-status" class="field-hint" aria-live="polite">平安证券官方暂不提供分钟 K 线；分钟盘自动按所选顺序故障转移并叠加平安实时快照。</p>
            </div>
          </section>
          <details class="advanced-config" id="data-source-editor"><summary>编辑行情来源</summary>
          <p class="field-hint">内置历史无需 Key。连接成功只代表本次检查，展示与模拟撮合资格分别确认。</p>
          <form id="data-source-form" class="stack-3" hidden>
            <div class="field"><label for="data-source-provider">选择要编辑的行情来源</label><select id="data-source-provider" class="select" aria-describedby="data-source-selection"></select></div>
            <p class="field-hint" id="data-source-selection" aria-live="polite"></p>
            <p class="field-hint">选择只切换编辑对象。保存记录来源配置，严格 Paper 的账户来源绑定在模拟页的账户配置中核对。</p>
            <div id="data-source-config-fields" class="grid-2"></div>
            <section id="tickflow-source-tools" class="stack-2" hidden aria-label="TickFlow 本机设置">
              <p id="tickflow-local-model-status" class="field-hint">本地模型状态未知；行情检查不会调用模型。</p>
              <p class="field-hint">官网注册网址：<span id="tickflow-registration-url">https://tickflow.org/auth/register/</span></p>
              <button type="button" class="btn" id="open-tickflow-registration">打开 TickFlow 官网注册页</button>
              <p id="tickflow-registration-status" class="field-hint" aria-live="polite"></p>
            </section>
            <details class="advanced-config" id="data-source-history-fallback-editor" hidden>
              <summary>历史备用来源</summary>
              <section id="data-source-history-fallbacks" class="stack-3" aria-label="历史日线备用来源" hidden></section>
            </details>
            <p id="data-source-credential-note" class="field-hint" hidden>已保存凭据不会回显。同一连接留空会保留原凭据。</p>
            <div class="button-row">
              <button type="submit" class="btn btn-primary" id="save-data-source">保存来源设置</button>
              <a class="btn" href="#configured-history-panel" id="open-source-history" hidden>读取日线样本</a>
              <button type="button" class="btn" id="read-tickflow-sample" hidden>读取一次三股行情</button>
              <button type="button" class="btn" id="cancel-data-source-test" hidden>取消当前请求</button>
            </div>
            <details id="data-source-check-options" class="advanced-config"><summary>可选检查与还原</summary>
              <div class="button-row">
                <button type="button" class="btn" id="cancel-data-source">取消未保存更改</button>
                <button type="button" class="btn" id="test-data-source">检查已保存配置</button>
                <button type="button" class="btn" id="save-and-check-tickflow" hidden>保存 Key 后检查一次</button>
              </div>
              <p class="field-hint" id="tickflow-save-check-contract">此操作先将 Key 保存到当前用户的受保护存储，再用已保存值检查一次固定三股。检查失败不会撤销保存。连接结果不代表用途授权或 Paper 资格。</p>
            </details>
            <p id="data-source-save-status" class="field-hint" aria-live="polite"></p>
            <p id="data-source-test-status" class="field-hint" aria-live="polite"></p>
          </form>
          </details>
          <details class="advanced-config" id="data-source-observations"><summary>高级行情选项</summary>
          <details class="advanced-config"><summary>查看全部来源与能力</summary><div id="data-source-list" class="stack-3" aria-live="polite"><p class="empty-state">正在读取已配置来源和可用预设。</p></div></details>
          <section id="configured-history-panel" class="stack-3" aria-labelledby="configured-history-title">
            <div>
              <span class="eyebrow">已配置数据源</span>
              <h4 id="configured-history-title" class="card-title">手动日线读取：TuShare / iFinD / HiThink / 免费 EF / AK</h4>
            </div>
            <p class="field-hint">仅在你点击抓取时调用服务端历史接口。TuShare / iFinD / HiThink 使用已保存凭据；EFINANCE / AKSHARE / BAOSTOCK 是无凭据免费日线，仅支持 1d / RAW，BaoStock 仅支持沪深 A 股；分钟仍仅 iFinD。本面板不读取、请求或显示凭据；打开设置、读取来源目录或切换来源均不会访问外部数据。免费读取只展示本次结果，不写原回测缓存，不授予模型输入、Paper 或执行资格。</p>
            <form id="configured-history-form" class="stack-3">
              <div class="grid-2">
                <div class="field"><label for="configured-history-provider">已配置来源</label><select id="configured-history-provider" class="select"></select></div>
                <div class="field"><label for="configured-history-interval">行情周期</label><select id="configured-history-interval" class="select"><option value="1d">日线</option><option value="1m">iFinD 一分钟（开始和结束日期需相同）</option></select></div>
                <div class="field"><label for="configured-history-symbol">证券代码</label><input id="configured-history-symbol" class="input" type="text" maxlength="64" autocomplete="off" placeholder="例如 600000.SH" required></div>
                <div class="field"><label for="configured-history-start">开始日期</label><input id="configured-history-start" class="input" type="date" required></div>
                <div class="field"><label for="configured-history-end">结束日期</label><input id="configured-history-end" class="input" type="date" required></div>
              </div>
              <div class="field"><label for="configured-history-adjust">复权方式</label><input id="configured-history-adjust" class="input" type="text" value="RAW · 不复权" disabled></div>
              <div class="button-row"><button id="configured-history-fetch" class="btn btn-primary" type="submit" disabled>抓取历史日线</button></div>
            </form>
            <p id="configured-history-status" class="field-hint" role="status" aria-live="polite">正在读取已配置的收费与免费日线来源状态。</p>
            <div id="configured-history-result" class="stack-2" aria-live="polite"></div>
            <p class="field-hint">使用已保存配置获取真实 RAW 行情。EFINANCE / AKSHARE / BAOSTOCK 免费项无需 Key，仅手动读取 1d / RAW；实际获取时间与来源发布时间分别显示，发布时间未知时不以获取时间代替。iFinD 支持日线与单日 09:30–15:00 的一分钟 OHLC；分钟结果在此显示，不写入日线缓存。成交量、成交额单位未确认时保留缺失，不能用于成交撮合；资金与成交仍属于模拟账户。</p>
          </section>
          </details>
        </section>
        <section class="card stack-3" id="personal-preferences" aria-labelledby="personal-preferences-title">
          <div class="card-header"><h3 class="card-title" id="personal-preferences-title">系统偏好</h3></div>
          <div class="stack-3">
            <p class="field-hint">下面显示希望启用的设置。保存成功、Windows 是否支持，以及当前是否实际生效会分别显示。</p>
            <label class="check"><input id="host-pref-keep-awake" type="checkbox" checked disabled>保持系统唤醒（默认开启）</label>
            <p class="field-hint">只请求系统避免自动睡眠；不阻止屏幕关闭、锁屏或强制睡眠。</p>
            <label class="check"><input id="host-pref-login-autostart" type="checkbox" disabled>登录 Windows 后自动启动</label>
            <label class="check"><input id="host-pref-windows-notifications" type="checkbox" disabled>启用 Windows 桌面通知</label>
            <div id="host-preferences-applied" class="stack-2" aria-live="polite">
              <p class="field-hint" data-host-pref-applied="keep_awake">保持唤醒：实际状态未读取。</p>
              <p class="field-hint" data-host-pref-applied="login_autostart">登录自启：实际状态未读取。</p>
              <p class="field-hint" data-host-pref-applied="windows_notifications">Windows 通知：实际状态未读取。</p>
            </div>
            <p id="host-preferences-load-status" class="field-hint" role="status" aria-live="polite">正在读取已保存偏好。</p>
            <p id="host-preferences-save-status" class="field-hint" role="status" aria-live="polite"></p>
            <div class="button-row">
              <button id="save-host-preferences" class="btn btn-primary" type="button" disabled>保存偏好</button>
              <button id="reset-host-preferences" class="btn" type="button" disabled>还原已保存选择</button>
              <button id="refresh-host-preferences" class="btn" type="button">重新读取偏好</button>
            </div>
          </div>
          <div class="button-row"><button id="settings-theme" class="btn" type="button">切换主题</button></div>
          <p class="field-hint">主题保存在本机当前账户目录，重开后沿用；保存失败时会提示未确认。</p>
        </section>
        <details class="card advanced-config" id="advanced-services">
          <summary>高级服务与维护</summary>
          <div class="stack-4">
        <section class="card custom-http-data-settings" aria-labelledby="custom-http-title">
          <div class="card-header">
            <div><span class="eyebrow">自定义研究数据</span><h3 id="custom-http-title" class="card-title">自定义 HTTP 数据</h3></div>
            <span id="custom-http-badge" class="pill pill-neutral">读取中</span>
          </div>
          <p class="field-hint">仅配置用户指定的 HTTP 数据来源。读取配置不会连接提供方；保存不会自动取数。试取数只展示本次真实返回样本和缺失信息，不代表行情覆盖、Paper 资格或交易准备状态。</p>
          <div class="button-row">
            <button id="custom-http-refresh" class="btn" type="button">重新读取已保存配置</button>
            <button id="custom-http-restore" class="btn" type="button" disabled>恢复已保存设置</button>
          </div>
          <p id="custom-http-status" class="field-hint" role="status" aria-live="polite">正在读取配置。</p>
          <form id="custom-http-form" class="stack-3">
            <fieldset id="custom-http-fieldset" class="stack-3" style="border:0;padding:0;margin:0;min-width:0;">
              <div class="grid-2">
                <div class="field"><label for="custom-http-url">服务基础 URL（仅源站）</label><input id="custom-http-url" class="input" type="url" maxlength="2048" autocomplete="off" placeholder="https://example.com" required></div>
                <div class="field"><label for="custom-http-path">接口路径</label><input id="custom-http-path" class="input" maxlength="1024" autocomplete="off" placeholder="/v1/bars" required></div>
                <div class="field"><label for="custom-http-method">请求方法</label><select id="custom-http-method" class="select"><option value="GET">GET</option><option value="POST">POST</option></select></div>
                <div class="field"><label for="custom-http-auth-type">认证类型</label><select id="custom-http-auth-type" class="select"><option value="NONE">无需认证</option><option value="BEARER">Bearer Token</option><option value="API_KEY_HEADER">API Key 自定义头</option></select></div>
                <div id="custom-http-auth-header-field" class="field" hidden><label for="custom-http-auth-header">API Key 头名称</label><input id="custom-http-auth-header" class="input" maxlength="128" autocomplete="off" placeholder="例如 X-API-Key"></div>
                <div id="custom-http-credential-field" class="field" hidden><label for="custom-http-credential-value">认证值</label><input id="custom-http-credential-value" class="input" type="password" maxlength="4096" autocomplete="new-password" placeholder="仅新建或轮换时填写；不会回显"></div>
                <div class="field"><label for="custom-http-record-path">响应记录路径</label><input id="custom-http-record-path" class="input" maxlength="512" autocomplete="off" placeholder="例如 data.items" required></div>
                <div class="field"><label for="custom-http-timeout-seconds">超时（秒，1–60）</label><input id="custom-http-timeout-seconds" class="input" type="number" min="1" max="60" step="1" required></div>
                <div class="field"><label for="custom-http-max-response-bytes">最大响应字节数</label><input id="custom-http-max-response-bytes" class="input" type="number" min="1024" max="2097152" step="1024" required></div>
                <div class="field"><label for="custom-http-max-records">最大记录数</label><input id="custom-http-max-records" class="input" type="number" min="1" max="5000" step="1" required></div>
              </div>
              <p id="custom-http-credential-status" class="field-hint">认证值未读取。</p>
              <label class="check"><input id="custom-http-clear-credential" type="checkbox" disabled>明确清除已保存认证值</label>
              <p class="field-hint">认证值不会回显。认证值留空表示保留；勾选“明确清除”才会删除。更改服务地址或认证绑定时，请输入新值或明确清除。</p>
              <section class="stack-2" aria-labelledby="custom-http-mapping-title">
                <div><h4 id="custom-http-mapping-title" class="card-title">字段映射</h4><p class="field-hint">左侧为标准目标字段，右侧填写 HTTP 记录中的源字段名或点路径。</p></div>
                <div class="grid-2">
                  <div class="field"><label for="custom-http-map-symbol">标的代码（目标 symbol）</label><input id="custom-http-map-symbol" class="input" maxlength="256" placeholder="symbol 或 data.code" required></div>
                  <div class="field"><label for="custom-http-map-timestamp">时间（目标 timestamp）</label><input id="custom-http-map-timestamp" class="input" maxlength="256" placeholder="timestamp 或 data.time" required></div>
                  <div class="field"><label for="custom-http-map-open">开盘价（目标 open）</label><input id="custom-http-map-open" class="input" maxlength="256" placeholder="open" required></div>
                  <div class="field"><label for="custom-http-map-high">最高价（目标 high）</label><input id="custom-http-map-high" class="input" maxlength="256" placeholder="high" required></div>
                  <div class="field"><label for="custom-http-map-low">最低价（目标 low）</label><input id="custom-http-map-low" class="input" maxlength="256" placeholder="low" required></div>
                  <div class="field"><label for="custom-http-map-close">收盘价（目标 close）</label><input id="custom-http-map-close" class="input" maxlength="256" placeholder="close" required></div>
                  <div class="field"><label for="custom-http-map-volume">成交量（目标 volume）</label><input id="custom-http-map-volume" class="input" maxlength="256" placeholder="volume" required></div>
                </div>
              </section>
              <div class="grid-2">
                <div class="field"><label for="custom-http-time-unit">时间单位</label><select id="custom-http-time-unit" class="select"><option value="ISO8601">ISO 8601</option><option value="EPOCH_SECONDS">Unix 秒</option><option value="EPOCH_MILLISECONDS">Unix 毫秒</option></select></div>
                <div class="field"><label for="custom-http-timezone">无时区时间的时区</label><input id="custom-http-timezone" class="input" maxlength="64" autocomplete="off" value="Asia/Shanghai" placeholder="Asia/Shanghai"></div>
                <div class="field"><label for="custom-http-price-unit">价格单位</label><select id="custom-http-price-unit" class="select"><option value="UNSPECIFIED">未指定</option><option value="CNY_PER_SHARE">人民币／股</option><option value="USD_PER_SHARE">美元／股</option><option value="OTHER_PER_SHARE">其他币种／股</option></select></div>
                <div class="field"><label for="custom-http-volume-unit">成交量单位</label><select id="custom-http-volume-unit" class="select"><option value="UNSPECIFIED">未指定</option><option value="SHARES">股</option><option value="LOTS">手</option><option value="CONTRACTS">合约</option></select></div>
              </div>
              <p class="field-hint">超时、响应大小和记录数均有明确上限；新配置默认值为 10 秒、256 KiB、500 条记录。</p>
              <div class="field"><label for="custom-http-read-request">试取数请求 JSON（GET 填 symbol/params；POST 填请求体）</label><textarea id="custom-http-read-request" class="input" rows="4" maxlength="8192" autocomplete="off" placeholder='{"symbol":"600000.SH","params":{"limit":20}}'></textarea></div>
            </fieldset>
            <div class="button-row">
              <button id="custom-http-save" class="btn btn-primary" type="submit" disabled>显式保存配置</button>
              <button id="custom-http-read" class="btn" type="button" disabled>试取数（读取已保存配置）</button>
            </div>
            <p id="custom-http-read-status" class="field-hint" role="status" aria-live="polite"></p>
            <div id="custom-http-preview" class="stack-2" aria-live="polite"></div>
            <section class="stack-2" aria-labelledby="custom-http-replay-title">
              <div>
                <h4 id="custom-http-replay-title" class="card-title">保存为分钟回测数据集</h4>
                <p class="field-hint">只保存最近一次完整试取数结果。此数据集供历史分钟回放使用；来源授权、发布时间和真实委托排队能力未验证，不表示实时行情接入或 Paper 可成交。</p>
              </div>
              <div class="grid-2">
                <div class="field"><label for="custom-http-replay-label">数据集名称</label><input id="custom-http-replay-label" class="input" maxlength="80" autocomplete="off" placeholder="例如 600000 分钟数据 2026-10-19"></div>
                <div class="field"><label for="custom-http-replay-timestamp-basis">时间列代表</label><select id="custom-http-replay-timestamp-basis" class="select"><option value="">请选择</option><option value="START">BAR_START · 分钟开始时间</option><option value="END">BAR_END · 分钟结束时间</option></select></div>
              </div>
              <button id="custom-http-replay-save" class="btn btn-primary" type="button" disabled>保存供历史回测</button>
              <p id="custom-http-replay-save-status" class="field-hint" role="status" aria-live="polite">先完成一次试取数。</p>
              <div id="custom-http-replay-dataset" class="stack-2" aria-live="polite"></div>
            </section>
          </form>
        </section>
        <section class="card data-plugin-settings" aria-labelledby="data-plugin-title">
          <div class="card-header">
            <div><span class="eyebrow">本机扩展</span><h3 id="data-plugin-title" class="card-title">本地数据插件</h3></div>
            <span class="pill pill-neutral">未验证</span>
          </div>
          <p class="field-hint">插件按当前账户隔离保存。每次安装或升级都要先预览，再明确确认；确认时会重新上传并核对同一包体。这里只允许有界只读请求，返回数据标记为未验证，不进入财务核心或 Paper 资格。</p>
          <div class="stack-3">
            <div class="field">
              <label for="data-plugin-package">选择插件 ZIP 包</label>
              <input id="data-plugin-package" class="input" type="file" accept=".zip,application/zip">
              <p class="field-hint">HTTP 上传沿用 512,000 字节请求上限；不接受本机路径。能力、许可证、文件摘要和目标操作会在安装前展示。</p>
            </div>
            <div class="button-row">
              <button id="data-plugin-preview" class="btn" type="button">校验并预览</button>
              <button id="data-plugin-confirm" class="btn btn-primary" type="button" hidden disabled>确认安装此插件</button>
            </div>
            <p id="data-plugin-preview-status" class="field-hint" role="status" aria-live="polite">尚未读取或执行任何插件动作。</p>
            <div id="data-plugin-preview-details" class="stack-2" aria-live="polite"></div>
          </div>
          <div class="card-header" style="margin-top:var(--space-4)">
            <h4 class="card-title">已安装版本</h4>
            <button id="data-plugin-refresh" class="btn" type="button">读取已安装插件</button>
          </div>
          <p class="field-hint">启用或停用需要再次点击确认。停用会阻止后续只读请求，但不会卸载插件或删除已保存来源档案；启用不会改变未验证来源状态、Paper 数据资格或执行权限。</p>
          <p id="data-plugin-status" class="field-hint" role="status" aria-live="polite">读取为用户点击触发；工作台刷新和模型回复不会启动插件动作。</p>
          <div id="data-plugin-installed-list" class="stack-3" aria-live="polite"></div>
          <section class="stack-2" aria-labelledby="data-plugin-read-title">
            <h4 id="data-plugin-read-title" class="card-title">明确触发只读请求</h4>
            <div class="field"><label for="data-plugin-read-id">已安装插件</label><select id="data-plugin-read-id" class="select" disabled><option value="">先读取已安装插件</option></select></div>
            <div class="field"><label for="data-plugin-read-parameters">只读请求参数（JSON 对象）</label><textarea id="data-plugin-read-parameters" class="input" rows="4" maxlength="16000">{}</textarea></div>
            <button id="data-plugin-run" class="btn" type="button">执行一次只读请求</button>
            <pre id="data-plugin-read-result" class="field-hint" role="status" aria-live="polite"></pre>
            <p class="field-hint">系统隔离不可用时会显示管理器返回的精确原因；输出不会被当作已核验行情或财务数据。</p>
          </section>
          <section class="stack-3" aria-labelledby="data-plugin-source-title">
            <h4 id="data-plugin-source-title" class="card-title">只读来源历史</h4>
            <p class="field-hint">成功的只读输出会尝试保存为本机来源档案；归档状态以只读请求返回的 source_saved 为准。来源为 UNVERIFIED_LOCAL_PLUGIN，paper_data_eligible=false，execution_authority=false。列表和详情只读取本机档案，不执行插件、不连接外部服务。</p>
            <div class="button-row">
              <button id="data-plugin-source-refresh" class="btn" type="button">读取来源历史</button>
              <span id="data-plugin-source-page-status" class="field-hint" role="status" aria-live="polite">来源历史尚未读取。</span>
            </div>
            <p id="data-plugin-source-status" class="field-hint" role="status" aria-live="polite">尚未读取当前账户的来源历史。</p>
            <div id="data-plugin-source-list" class="stack-2" aria-live="polite"></div>
            <nav class="button-row" aria-label="插件来源历史分页">
              <button id="data-plugin-source-previous" class="btn" type="button" disabled>上一页</button>
              <button id="data-plugin-source-next" class="btn" type="button" disabled>下一页</button>
            </nav>
            <section class="stack-2" aria-labelledby="data-plugin-source-detail-title">
              <h5 id="data-plugin-source-detail-title" class="card-title">所选来源详情</h5>
              <p id="data-plugin-source-detail-status" class="field-hint" role="status" aria-live="polite"></p>
              <pre id="data-plugin-source-detail" class="field-hint" aria-live="polite"></pre>
              <button id="data-plugin-source-export" class="btn" type="button" hidden disabled>下载完整 JSON</button>
            </section>
          </section>
        </section>
        <section class="card mcp-data-settings" aria-labelledby="mcp-data-title">
          <div class="card-header">
            <div><span class="eyebrow">只读研究数据</span><h3 id="mcp-data-title" class="card-title">MCP 数据服务</h3></div>
            <span class="pill pill-neutral">未验证</span>
          </div>
          <p class="field-hint">服务配置按当前账户保存。页面打开、工作台刷新和模型回复都不会连接服务。发现工具、选择允许项和每次调用都必须由你单独点击；结果只是未验证研究来源，不会进入订单、账本、策略批准或 Paper 资格。</p>
          <div class="button-row"><button id="mcp-refresh" class="btn" type="button">读取本账户 MCP 服务</button></div>
          <p id="mcp-status" class="field-hint" role="status" aria-live="polite">尚未读取配置，也未连接或启动任何 MCP 服务。</p>
          <div id="mcp-server-list" class="stack-3" aria-live="polite"></div>
          <form id="mcp-config-form" class="stack-3" hidden>
            <h4 id="mcp-config-heading" class="card-title">添加只读服务</h4>
            <div class="grid-2">
              <div class="field"><label for="mcp-server-id">服务 ID</label><input id="mcp-server-id" class="input" maxlength="48" autocomplete="off"></div>
              <div class="field"><label for="mcp-display-name">显示名称</label><input id="mcp-display-name" class="input" maxlength="96" autocomplete="off"></div>
            </div>
            <div class="grid-2">
              <div class="field"><label for="mcp-transport">传输方式</label><select id="mcp-transport" class="select"><option value="http">HTTP（HTTPS 或本地私网）</option><option value="stdio">stdio（隔离进程）</option></select></div>
              <label class="check"><input id="mcp-enabled" type="checkbox" checked>启用（仍需人工发现和调用）</label>
            </div>
            <div id="mcp-http-fields" class="grid-2">
              <div class="field"><label for="mcp-base-url">服务地址</label><input id="mcp-base-url" class="input" maxlength="2048" autocomplete="off" placeholder="https://… 或受限本地地址"></div>
              <div class="field"><label for="mcp-network">网络范围</label><select id="mcp-network" class="select"><option value="REMOTE">云端 HTTPS</option><option value="PRIVATE">本地／私网 HTTP</option></select></div>
              <div class="field"><label for="mcp-http-auth-mode">HTTP 认证方式</label><select id="mcp-http-auth-mode" class="select"><option value="NONE">无认证</option><option value="BEARER">Bearer Token</option><option value="CUSTOM_HEADER">自定义认证头</option></select></div>
              <div class="field" id="mcp-http-auth-header-field" hidden><label for="mcp-http-auth-header">认证头名称</label><input id="mcp-http-auth-header" class="input" maxlength="128" autocomplete="off" placeholder="例如 X-API-Key"></div>
              <div class="field" id="mcp-http-auth-secret-field" hidden><label for="mcp-http-auth-secret">HTTP 凭据（留空保留现有值）</label><input id="mcp-http-auth-secret" class="input" type="password" maxlength="8192" autocomplete="new-password"></div>
              <label id="mcp-http-clear-secret-field" class="check" hidden><input id="mcp-http-clear-secret" type="checkbox">明确清除已保存的 HTTP 凭据</label>
              <p class="field-hint">Bearer 和自定义认证头的值只保存在当前账户 DPAPI 秘密库；配置读取不会回填明文。留空保存保留已保存值；轮换后请重新手动发现。清除需要单独勾选。MCP 地址沿用现有 HTTPS／本地网络校验，地址查询参数不作为凭据存储；任何重定向都会拒绝。</p>
            </div>
            <div id="mcp-stdio-fields" class="stack-2" hidden>
              <div class="field"><label for="mcp-command">程序绝对路径</label><input id="mcp-command" class="input" maxlength="1024" autocomplete="off"></div>
              <div class="field"><label for="mcp-args">启动参数（JSON 数组）</label><textarea id="mcp-args" class="input" rows="2" maxlength="16000">[]</textarea></div>
              <div class="grid-2">
                <div class="field"><label for="mcp-cwd">工作目录</label><input id="mcp-cwd" class="input" maxlength="1024" autocomplete="off"></div>
                <div class="field"><label for="mcp-scope-root">隔离文件范围目录</label><input id="mcp-scope-root" class="input" maxlength="1024" autocomplete="off"></div>
              </div>
              <div class="field"><label for="mcp-env-keys">环境变量名（逗号分隔）</label><input id="mcp-env-keys" class="input" maxlength="1024" autocomplete="off" placeholder="例如 DATA_TOKEN"></div>
              <div class="field"><label for="mcp-secret-values">本机密钥值（JSON 对象，留空保留当前值）</label><input id="mcp-secret-values" class="input" type="password" maxlength="16000" autocomplete="new-password" spellcheck="false" placeholder="{&quot;DATA_TOKEN&quot;:&quot;&quot;}"><div class="button-row"><button id="mcp-toggle-secret-values" class="btn btn-sm" type="button" aria-controls="mcp-secret-values" aria-pressed="false">显示本次输入</button></div></div>
              <p class="field-hint">已保存密钥仅存于现有 Windows DPAPI 秘密存储，不回填明文；显隐只用于本次输入，保存、失败和取消编辑都会清空本次输入。配置不会安装软件。发现或调用前会展示程序路径、参数、工作目录、范围与程序摘要，并要求本次会话明确批准；缺少 AppContainer 时不会降级运行。</p>
            </div>
            <div class="button-row">
              <button id="mcp-save-config" class="btn btn-primary" type="submit">保存服务配置</button>
              <button id="mcp-cancel-config" class="btn" type="button">取消编辑</button>
            </div>
          </form>
          <div class="button-row"><button id="mcp-add-server" class="btn" type="button">添加 MCP 服务</button></div>
          <section id="mcp-discovery-panel" class="stack-3" hidden aria-labelledby="mcp-discovery-title">
            <h4 id="mcp-discovery-title" class="card-title">手动发现并选择工具</h4>
            <div class="field"><label for="mcp-selected-server">服务</label><select id="mcp-selected-server" class="select"><option value="">先读取服务</option></select></div>
            <div id="mcp-stdio-approval" class="stack-2" hidden>
              <p id="mcp-stdio-preview-text" class="field-hint" aria-live="polite">stdio 服务需要先预览并批准本次会话。</p>
              <div class="button-row"><button id="mcp-stdio-preview" class="btn" type="button">预览 stdio 启动范围</button><button id="mcp-stdio-approve" class="btn btn-primary" type="button" hidden disabled>确认批准此程序</button></div>
            </div>
            <div class="button-row"><button id="mcp-discover" class="btn" type="button">现在发现工具</button><button id="mcp-save-allowed" class="btn btn-primary" type="button" disabled>保存勾选的允许工具</button></div>
            <div id="mcp-tool-list" class="stack-2" aria-live="polite"></div>
            <section class="stack-2" aria-labelledby="mcp-call-title">
              <h4 id="mcp-call-title" class="card-title">手动调用一个已允许工具</h4>
              <div class="field"><label for="mcp-tool-select">工具</label><select id="mcp-tool-select" class="select" disabled><option value="">先发现并保存允许工具</option></select></div>
              <div class="field"><label for="mcp-tool-arguments">参数（JSON 对象，最多 16 KiB）</label><textarea id="mcp-tool-arguments" class="input" rows="4" maxlength="16000">{}</textarea></div>
              <button id="mcp-run" class="btn btn-primary" type="button">明确调用一次</button>
              <pre id="mcp-result" class="field-hint" role="status" aria-live="polite"></pre>
              <button id="mcp-save-source" class="btn" type="button" hidden disabled>将本次结果保存为研究来源</button>
            </section>
          </section>
          <section class="stack-2" aria-labelledby="mcp-sources-title">
            <div class="card-header"><h4 id="mcp-sources-title" class="card-title">已保存的研究来源</h4><button id="mcp-source-refresh" class="btn" type="button">读取来源目录</button></div>
            <div id="mcp-source-list" class="stack-2" aria-live="polite"><p class="empty-state">来源目录需点击读取。</p></div>
            <pre id="mcp-source-detail" class="field-hint" aria-live="polite"></pre>
          </section>
        </section>
        <section class="grid-2">
          <article class="card">
            <div class="card-header"><div><span class="eyebrow">绑定摘要</span><h3 class="card-title">当前账户配置</h3></div></div>
            <p id="settings-bindings" class="field-hint">正在读取配置绑定。</p>
          </article>
          <article class="card">
            <div class="card-header"><div><span class="eyebrow">资源缺口</span><h3 class="card-title">运行资源</h3></div>
              <span id="settings-gap-count" class="pill pill-neutral">—</span></div>
            <ul id="settings-gap-list" aria-live="polite"><li>等待后端返回。</li></ul>
            <p class="field-hint">保存配置或装配不会把缺口清零；真实能力需独立证明。</p>
          </article>
        </section>
        <section class="card background-lifecycle-settings" aria-labelledby="background-lifecycle-title">
          <div class="card-header"><div><span class="eyebrow">后台运行</span><h3 id="background-lifecycle-title" class="card-title">后台与系统偏好</h3></div></div>
          <label class="check"><input type="checkbox" id="aqn-developer-mode">开发者 / 严格 Paper 验收模式</label>
          <div id="background-runtime-status" aria-live="polite"><p class="empty-state">正在读取后台状态。</p></div>
          <div id="background-lifecycle-guidance"></div>
        </section>
        <section class="card profile-backup-settings" aria-labelledby="profile-backup-title">
          <div class="card-header">
            <div><span class="eyebrow">账户数据保护</span><h3 id="profile-backup-title" class="card-title">备份与同账户恢复</h3></div>
          </div>
          <p class="field-hint">备份创建、检查和恢复都需要你明确点击。恢复只写入本机服务管理的新目录，不覆盖当前账户或已有目标；页面只接受备份编号和目录名，不接收任意路径或命令。</p>
          <details class="advanced-config" id="profile-backup-authority-help">
            <summary>首次使用时初始化备份校验服务</summary>
            <p class="field-hint">初始化仅建立本机备份完整性校验所需的权威记录，不创建备份、不迁移账户，也不启动 Paper。只有点击下面的按钮才会执行。</p>
            <button id="profile-backup-initialize" class="btn" type="button">初始化本机备份校验服务</button>
            <p id="profile-backup-authority-status" class="field-hint" role="status" aria-live="polite"></p>
          </details>
          <div class="button-row">
            <button id="profile-backup-refresh" class="btn" type="button">读取备份列表</button>
            <button id="profile-backup-capture" class="btn btn-primary" type="button">创建当前账户备份</button>
          </div>
          <p id="profile-backup-list-status" class="field-hint" role="status" aria-live="polite">尚未读取本机备份列表。</p>
          <div class="field">
            <label for="profile-backup-bundle">选择本机备份</label>
            <select id="profile-backup-bundle" class="select" disabled><option value="">先读取备份列表</option></select>
          </div>
          <details class="advanced-config" id="profile-backup-target-completion">
            <summary>我正在新恢复目标中，完成同账户核验</summary>
            <p class="field-hint">仅在刚打开的新恢复目标窗口使用。选择创建该目标的同一备份；目标所有者会再次核验来源、账户身份和 STOPPED 状态，并原子完成恢复记录。不要在原账户窗口点击。</p>
            <div class="field">
              <label for="profile-backup-completion-bundle">恢复目标对应的来源备份</label>
              <select id="profile-backup-completion-bundle" class="select" disabled><option value="">先读取备份列表</option></select>
            </div>
            <div class="button-row">
              <button id="profile-backup-complete" class="btn btn-primary" type="button" disabled>核验并完成恢复目标</button>
              <button id="profile-backup-recheck-completion" class="btn" type="button" hidden>重新核验／继续</button>
            </div>
            <p id="profile-backup-completion-status" class="field-hint" role="status" aria-live="polite">待完成目标保持 STOPPED；清单或 HTTP 成功都不能证明恢复完成。</p>
          </details>
          <div class="button-row">
            <button id="profile-backup-inspect" class="btn" type="button" disabled>检查所选备份</button>
          </div>
          <p id="profile-backup-inspect-status" class="field-hint" role="status" aria-live="polite">检查通过后才可恢复；旧版本或跨版本迁移资格不会由此推定。</p>
          <form id="profile-backup-restore-form" class="stack-3" hidden>
            <div class="field">
              <label for="profile-backup-target-name">新恢复目标目录名</label>
              <input id="profile-backup-target-name" class="input" type="text" maxlength="64" pattern="[A-Za-z0-9][A-Za-z0-9._-]{0,63}" autocomplete="off" aria-describedby="profile-backup-target-name-help" required placeholder="恢复前检查备份以读取目标名规则">
              <button id="profile-backup-generate-target-name" class="btn btn-sm" type="button" hidden>生成兼容目录名</button>
              <p id="profile-backup-target-name-help" class="field-hint">检查备份后显示适用的恢复目标名规则。目标必须尚不存在；不能输入路径。只读查询不会提交恢复。</p>
            </div>
            <div class="button-row">
              <button id="profile-backup-query-target-status" class="btn" type="button" disabled>只读查询目标状态</button>
              <button id="profile-backup-restore" class="btn btn-primary" type="submit" disabled>恢复到新目标</button>
            </div>
          </form>
          <p id="profile-backup-restore-status" class="field-hint" role="status" aria-live="polite"></p>
          <section id="profile-backup-target-status" class="stack-2" aria-label="恢复目标状态" hidden>
            <h4 class="card-title">恢复目标与完成状态</h4>
            <p id="profile-backup-pending-status" class="field-hint" role="status" aria-live="polite"></p>
            <div id="profile-backup-completion-actions" class="button-row">
              <button id="profile-backup-target-refresh" class="btn" type="button" hidden disabled>刷新恢复目标状态</button>
            </div>
            <div id="profile-backup-financial-status" class="field-hint" aria-live="polite"></div>
            <div class="button-row">
              <button id="profile-backup-financial-check" class="btn" type="button" hidden disabled>重新读取财务档案</button>
              <a id="profile-backup-history-link" class="btn" href="/history.html" hidden>打开财务与恢复历史</a>
            </div>
          </section>
        </section>
        <section class="card">
          <div class="card-header"><div><span class="eyebrow">安全</span><h3 class="card-title">Broker / Live</h3></div></div>
          <p class="field-hint">真实交易与 Broker 能力在前后端保持锁定；本页不能解除。</p>
          <div class="stack-2">
            <div style="display:flex;justify-content:space-between;"><span class="field-hint">broker_enabled</span><span class="pill pill-positive">false</span></div>
            <div style="display:flex;justify-content:space-between;"><span class="field-hint">live_enabled</span><span class="pill pill-positive">false</span></div>
          </div>
        </section>
          </div>
        </details>
      </div>
    </main>
  </div>
  <div id="global-notice" class="notice" role="status" aria-live="polite"><div class="notice-title"></div><div class="notice-body"></div></div>
  <script src="/assets/account-context.js" defer><\/script>
  <script type="module" src="/js/app.js"><\/script>
  <script type="module" src="/js/pages/settings.js"><\/script>
  <script type="module" src="/js/pages/profile-backup.js"><\/script>
</body>
</html>
`;export{e as default};
