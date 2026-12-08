// Reusable UI component renderers.

import { escapeHtml } from './format.js';

export function pill(text, variant = 'neutral') {
  return `<span class="pill pill-${variant}"><span class="pill-dot" aria-hidden="true"></span>${escapeHtml(text)}</span>`;
}

export function card(title, children, options = {}) {
  const subtitle = options.subtitle ? `<p class="card-subtitle">${escapeHtml(options.subtitle)}</p>` : '';
  const action = options.action || '';
  return `
    <article class="card ${options.className || ''}">
      <div class="card-header">
        <div>
          <h3 class="card-title">${escapeHtml(title)}</h3>
          ${subtitle}
        </div>
        ${action}
      </div>
      ${children}
    </article>`;
}

export function emptyState(message) {
  return `
    <div class="empty" role="status">
      <div class="empty-icon" aria-hidden="true">✦</div>
      <p>${escapeHtml(message)}</p>
    </div>`;
}

export function notice(title, message) {
  const el = document.getElementById('global-notice');
  if (!el) return;
  el.querySelector('.notice-title').textContent = title;
  el.querySelector('.notice-body').textContent = message;
  el.classList.add('visible');
  setTimeout(() => el.classList.remove('visible'), 5000);
}

export function renderStatusLine(label, value, valueClass = '') {
  return `
    <div style="display:flex;justify-content:space-between;align-items:center;padding:var(--space-2) 0;border-bottom:1px solid var(--color-line);">
      <span style="color:var(--color-muted);font-size:var(--text-xs);">${escapeHtml(label)}</span>
      <span class="${valueClass}" style="font-weight:var(--font-semibold);">${escapeHtml(value)}</span>
    </div>`;
}

export function renderReadinessBadge(state) {
  const ready = state === 'READY';
  return pill(ready ? '就绪' : '未就绪', ready ? 'positive' : 'warning');
}

export function renderLockBadge() {
  return pill('Paper / Shadow · Broker 锁定', 'positive');
}

export function confirmDialog({ title, message, onConfirm, confirmText = '确认', danger = false }) {
  const backdrop = document.getElementById('confirm-backdrop');
  const modal = backdrop.querySelector('.modal');
  const titleEl = modal.querySelector('.modal-title');
  const bodyEl = modal.querySelector('.modal-body');
  const confirmBtn = modal.querySelector('[data-confirm]');
  const cancelBtn = modal.querySelector('[data-cancel]');

  titleEl.textContent = title;
  bodyEl.textContent = message;
  confirmBtn.textContent = confirmText;
  confirmBtn.className = `btn ${danger ? 'btn-danger' : 'btn-primary'}`;

  backdrop.classList.add('visible');

  const cleanup = () => {
    backdrop.classList.remove('visible');
    confirmBtn.onclick = null;
    cancelBtn.onclick = null;
  };

  confirmBtn.onclick = () => {
    cleanup();
    onConfirm();
  };
  cancelBtn.onclick = cleanup;

  // Focus trap is handled by accessibility.js if loaded.
  confirmBtn.focus();
}
