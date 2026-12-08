// Keep deep links to provider editors and the embedded source settings page intact.
const settingsUrl = new URL(window.location.href);
if (settingsUrl.pathname === '/settings.html' && [null, 'paper'].includes(settingsUrl.searchParams.get('mode'))
    && window.top === window && !settingsUrl.hash && !settingsUrl.searchParams.has('provider')
    && !settingsUrl.searchParams.has('advanced') && !settingsUrl.searchParams.has('surface')) {
  settingsUrl.pathname = '/app/';
  settingsUrl.search = '?mode=paper';
  settingsUrl.hash = '/quick';
  window.location.replace(settingsUrl.href);
}
