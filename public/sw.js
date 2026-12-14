// Service worker mínimo: hace el juego instalable. Siempre pide la versión nueva a internet (no guarda copias viejas).
self.addEventListener('install',e=>self.skipWaiting());
self.addEventListener('activate',e=>e.waitUntil(self.clients.claim()));
self.addEventListener('fetch',e=>{});
