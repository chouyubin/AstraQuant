// Shared shell fragments for production HTML pages.

const PRIMARY_NAV = [
  { view: 'home', label: '工作台' },
  { view: 'ledger', label: '账本' },
  { view: 'history', label: '历史', href: '/history.html' },
  { view: 'quick', label: '设置' },
];

export function developerMode() {
  return globalThis.localStorage?.getItem('aqn_developer_mode') === 'true';
}

export function primarySection(current) {
  if (current === 'history') return 'history';
  if (['ledger', 'simulation'].includes(current)) return 'ledger';
  if (['quick', 'setup', 'settings', 'accounts', 'data'].includes(current)) return 'quick';
  return 'home';
}

// Ancillary pages and the hash router share the same primary destinations.
export function renderProductNavigation(current, { terminal = false } = {}) {
  globalThis.document?.documentElement?.classList?.toggle('aqn-developer', developerMode());
  const section = primarySection(current);
  return PRIMARY_NAV.map(({ view, label, href }) => {
    const active = view === section ? 'page' : 'false';
    if (href) return `<a href="${href}" aria-current="${active}">${label}</a>`;
    return terminal
      ? `<button type="button" data-nav="${view}" aria-current="${active}">${label}</button>`
      : `<a href="/app/?mode=paper#/${view}" aria-current="${active}">${label}</a>`;
  }).join('');
}

export function mountProductShell(page, root = document) {
  const layout = root.querySelector('.shell');
  const sidebar = root.querySelector('.shell > .sidebar');
  const placeholder = root.querySelector('[data-product-shell]') || sidebar;
  if (!placeholder) return false;
  const main = root.querySelector('main');
  if (main && !main.id) main.id = 'main-content';
  const header = root.createElement('header');
  header.className = 'product-masthead';
  const inner = root.createElement('div');
  inner.className = 'product-mast-inner';
  const brand = root.createElement('div');
  brand.className = 'brand';
  brand.innerHTML = '<span class="brand-mark" aria-hidden="true">Q</span><div class="brand-text">QuantVista<small>PAPER</small></div>';
  const accountLabel = placeholder.querySelector?.('#current-account-label');
  if (accountLabel) brand.querySelector('small')?.append(' · ', accountLabel);
  inner.append(brand);
  const nav = root.createElement('nav');
  nav.className = 'pillnav';
  nav.id = 'nav';
  nav.setAttribute('aria-label', '主导航');
  nav.innerHTML = renderProductNavigation(page);
  const safety = root.createElement('span');
  safety.className = 'field-hint';
  safety.textContent = 'Paper / Shadow · 无真实提交';
  inner.append(nav, safety);
  header.append(inner);
  placeholder.replaceWith(header);
  (layout || root.body)?.classList.add('product-page-shell');
  return true;
}

export function shellHead(title, page) {
  return `<!doctype html>
<html lang="zh-CN" data-theme="light">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="theme-color" content="#f5f7fb" media="(prefers-color-scheme: light)">
  <meta name="theme-color" content="#0b1220" media="(prefers-color-scheme: dark)">
  <title>QuantVista · ${title}</title>
  <link rel="stylesheet" href="/design-system/tokens.css">
  <link rel="stylesheet" href="/design-system/light.css">
  <link rel="stylesheet" href="/design-system/dark.css">
  <link rel="stylesheet" href="/design-system/base.css">
  <link rel="stylesheet" href="/design-system/components.css">
</head>
<body data-page="${page}">
  <a href="#main-content" class="skip-link">跳转到主内容</a>
  <div class="shell">
    <aside class="sidebar" aria-label="主导航">
      <div class="brand">
        <span class="brand-mark" aria-hidden="true">Q</span>
        <div>星利兴科技 · QuantVista<small>PAPER</small></div>
      </div>
      <p class="product-note">AI 投研与模拟交易</p>
      <nav aria-label="主菜单"><ul class="nav-list" id="main-nav"></ul></nav>
      <div class="sidebar-bottom">
        <span class="safe-dot" aria-hidden="true"></span>
        <div><b>安全模拟环境</b><small>Paper / Shadow · 无真实提交</small></div>
      </div>
    </aside>
    <main id="main-content" class="main">
      <header class="topbar">
        <div>
          <div class="crumb">QUANTVISTA <span>/</span> ${title.toUpperCase()}</div>
          <h1>${title}</h1>
        </div>
        <div class="top-actions">
          <button id="theme-toggle" class="btn btn-ghost icon-btn" aria-label="切换深色/亮色主题" type="button">◐</button>
          <button id="refresh-workbench" class="btn" type="button">刷新状态</button>
        </div>
      </header>
      <div class="stack-4" id="page-root"></div>
    </main>
  </div>
  <div id="global-notice" class="notice" role="status" aria-live="polite">
    <div class="notice-title"></div>
    <div class="notice-body"></div>
  </div>
  <div id="confirm-backdrop" class="modal-backdrop" role="dialog" aria-modal="true" aria-labelledby="confirm-title">
    <div class="modal">
      <h3 id="confirm-title" class="modal-title"></h3>
      <div class="modal-body"></div>
      <div class="modal-actions">
        <button class="btn" data-cancel type="button">取消</button>
        <button class="btn btn-primary" data-confirm type="button">确认</button>
      </div>
    </div>
  </div>
`;
}
