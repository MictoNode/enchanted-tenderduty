// Node Monitor Service Worker
const CACHE_NAME = 'node-monitor-v12';
const STATIC_ASSETS = [
    '/',
    '/index.html',
    // Versioned URLs as referenced by index.html: precaching the bare path can
    // pick up an hour-old edge copy of the stylesheet, and cache-first then
    // pins it. Bump these together with index.html.
    '/css/styles.css?v=15',
    '/js/lodash.min.js',
    '/grid.js?v=12',
    '/status.js?v=13',
    '/icon-192.png',
    '/icon-512.png',
    '/manifest.json'
];

// Install event - cache static assets
self.addEventListener('install', (event) => {
    event.waitUntil(
        caches.open(CACHE_NAME)
            .then((cache) => {
                console.log('[SW] Caching static assets');
                // cache:'reload' bypasses the HTTP cache: a version bump must
                // ship the current files, not a heuristically-fresh stale copy.
                return cache.addAll(STATIC_ASSETS.map((url) => new Request(url, { cache: 'reload' })));
            })
            .then(() => self.skipWaiting())
    );
});

// Activate event - clean up old caches
self.addEventListener('activate', (event) => {
    event.waitUntil(
        caches.keys().then((cacheNames) => {
            return Promise.all(
                cacheNames
                    .filter((name) => name !== CACHE_NAME)
                    .map((name) => {
                        console.log('[SW] Deleting old cache:', name);
                        return caches.delete(name);
                    })
            );
        }).then(() => self.clients.claim())
    );
});

// Fetch event - network first for API, cache first for static
self.addEventListener('fetch', (event) => {
    const url = new URL(event.request.url);

    // Skip WebSocket connections
    if (url.protocol === 'ws:' || url.protocol === 'wss:') {
        return;
    }

    // Dynamic endpoints must never be served from the static cache. In
    // particular /state was cached cache-first, so a reload showed an old
    // snapshot while the websocket was still connecting.
    if (event.request.method !== 'GET' ||
        url.pathname === '/state' || url.pathname === '/logs' ||
        url.pathname === '/logsenabled' || url.pathname === '/ws' ||
        url.pathname.startsWith('/api') || url.pathname === '/websocket') {
        return; // Let the browser handle these normally
    }

    // For static assets, use cache-first strategy
    event.respondWith(
        caches.match(event.request, { ignoreSearch: true })
            .then((cachedResponse) => {
                if (cachedResponse) {
                    // Return cached version but also fetch new version in background
                    fetch(event.request).then((networkResponse) => {
                        if (networkResponse && networkResponse.status === 200) {
                            caches.open(CACHE_NAME).then((cache) => {
                                cache.put(event.request, networkResponse);
                            });
                        }
                    }).catch(() => { });
                    return cachedResponse;
                }

                // Not in cache, fetch from network
                return fetch(event.request).then((networkResponse) => {
                    if (networkResponse && networkResponse.status === 200) {
                        const responseToCache = networkResponse.clone();
                        caches.open(CACHE_NAME).then((cache) => {
                            cache.put(event.request, responseToCache);
                        });
                    }
                    return networkResponse;
                });
            })
    );
});
