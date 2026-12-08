// Accessibility helpers: focus trap, first-error focus, ESC close.

export function trapFocus(container) {
  const focusable = container.querySelectorAll(
    'a[href], button, input, select, textarea, [tabindex]:not([tabindex="-1"])'
  );
  if (focusable.length === 0) return () => {};
  const first = focusable[0];
  const last = focusable[focusable.length - 1];

  function handler(e) {
    if (e.key !== 'Tab') return;
    if (e.shiftKey && document.activeElement === first) {
      e.preventDefault();
      last.focus();
    } else if (!e.shiftKey && document.activeElement === last) {
      e.preventDefault();
      first.focus();
    }
  }

  container.addEventListener('keydown', handler);
  first.focus();
  return () => container.removeEventListener('keydown', handler);
}

export function focusFirstError(form) {
  const invalid = form.querySelector('[aria-invalid="true"], :invalid');
  if (invalid) invalid.focus();
}

export function onEscape(handler) {
  function keydown(e) {
    if (e.key === 'Escape') handler(e);
  }
  document.addEventListener('keydown', keydown);
  return () => document.removeEventListener('keydown', keydown);
}
