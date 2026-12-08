import { mountProductShell } from './shell.js';
import { initTheme } from './state.js';
import { initSidebar } from './router.js';

initTheme();
mountProductShell(document.body.dataset.page);
initSidebar();
