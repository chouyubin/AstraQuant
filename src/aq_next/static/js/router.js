// Shared controls for the legacy standalone pages.

export function initSidebar() {
  const toggle = document.getElementById('theme-toggle');
  if (toggle) {
    toggle.addEventListener('click', async () => {
      const current = document.documentElement.getAttribute('data-theme') || 'light';
      const { setTheme } = await import('./state.js');
      setTheme(current === 'light' ? 'dark' : 'light');
    });
  }
}
