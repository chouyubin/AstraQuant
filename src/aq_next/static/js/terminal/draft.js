// Preserve an operator's unsubmitted form values across a status repaint.
// A write that changes the authoritative account stage removes the form, so
// restoration naturally does nothing in that case.

const scopeOf = element => element.closest?.('[data-draft-scope]')?.getAttribute('data-draft-scope') ?? null;
const editable = element => !element.readOnly && !element.disabled && element.type !== 'file';
const preserved = element => element.hasAttribute?.('data-draft-preserve') === true;

export function captureDraft(root, documentRoot = document) {
  const values = new Map();
  const disclosures = new Map();
  const active = documentRoot.activeElement;
  let focus = null;
  for (const element of root.querySelectorAll('input[id], select[id], textarea[id]')) {
    if (!editable(element) && !preserved(element)) continue;
    values.set(element.id, { value: element.value, checked: element.checked, scope: scopeOf(element) });
    if (element === active) {
      focus = { id: element.id, start: element.selectionStart, end: element.selectionEnd,
        direction: element.selectionDirection, scope: scopeOf(element) };
    }
  }
  if (!focus) {
    const targetId = active?.getAttribute?.('data-draft-focus-target');
    if (typeof targetId === 'string' && /^[A-Za-z][A-Za-z0-9_-]{0,127}$/.test(targetId)) {
      focus = {
        id: targetId, start: null, end: null, scope: scopeOf(active),
        unscoped: active.getAttribute?.('data-draft-focus-unscoped') === 'true',
      };
    }
  }
  for (const element of root.querySelectorAll('details[id]')) {
    if (typeof element.open !== 'boolean') continue;
    disclosures.set(element.id, { open: element.open === true, scope: scopeOf(element) });
  }
  return { values, disclosures, focus };
}

export function restoreDraft(root, draft, escape = CSS.escape) {
  for (const [id, saved] of draft.disclosures ?? []) {
    const element = root.querySelector(`#${escape(id)}`);
    if (!element || typeof element.open !== 'boolean' || scopeOf(element) !== (saved.scope ?? null)) continue;
    element.open = saved.open;
  }
  for (const [id, saved] of draft.values) {
    const element = root.querySelector(`#${escape(id)}`);
    if (!element || (!editable(element) && !preserved(element)) || scopeOf(element) !== (saved.scope ?? null)) continue;
    element.value = saved.value;
    if ('checked' in element) element.checked = saved.checked;
  }
  if (!draft.focus) return;
  const active = root.querySelector(`#${escape(draft.focus.id)}`);
  const focusable = active && typeof active.focus === 'function'
    && (editable(active) || preserved(active) || active.hasAttribute?.('tabindex') === true);
  if (!focusable || (!draft.focus.unscoped
      && scopeOf(active) !== (draft.focus.scope ?? null))) return;
  active.focus({ preventScroll: true });
  if (typeof active.setSelectionRange === 'function' && typeof draft.focus.start === 'number') {
    active.setSelectionRange(draft.focus.start, draft.focus.end, draft.focus.direction);
  }
}

const INTERACTIVE_TAGS = new Set(['INPUT', 'TEXTAREA', 'SELECT']);

export function shouldDeferBackgroundRender(root, {
  imeComposing = false, preserveChatDraft = true, documentRoot = typeof document !== 'undefined' ? document : null,
} = {}) {
  if (!root) return false;
  if (imeComposing) return true;
  const active = documentRoot?.activeElement || null;
  if (active && typeof root.contains === 'function' && root.contains(active)) {
    const tag = String(active.tagName || '').toUpperCase();
    if (INTERACTIVE_TAGS.has(tag) && !active.disabled && (!active.readOnly || tag === 'SELECT')) {
      return true;
    }
    if (active.isContentEditable === true || active.getAttribute?.('contenteditable') === 'true') {
      return true;
    }
    if (active.matches?.('[data-market-symbol], [data-market-interval]')) return true;
  }
  const chatInput = root.querySelector?.('#home-chat-message');
  if (preserveChatDraft && chatInput && String(chatInput.value || '').trim().length > 0) {
    return true;
  }
  if (root.querySelector?.('[data-chat-settings][open], [data-effort-menu]:not([hidden]), [data-chat-sandbox-order-card]:not([data-order-done="true"]), [data-home-chat-sending="true"], .market-chart-zoom[open]')) {
    return true;
  }
  return false;
}
