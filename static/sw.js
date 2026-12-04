const SW_VERSION = 'v1.0.38';
const SHELL_CACHE = `hw-portal-shell-${SW_VERSION}`;
const RUNTIME_CACHE = `hw-portal-runtime-${SW_VERSION}`;
const API_CACHE = `hw-portal-api-${SW_VERSION}`;
const MEDIA_CACHE = `hw-portal-media-${SW_VERSION}`;

const VALID_CACHES = new Set([SHELL_CACHE, RUNTIME_CACHE, API_CACHE, MEDIA_CACHE]);

const PRECACHE_URLS = [
  '/',
  '/manifest.webmanifest',
  '/static/pwa/icon-192.png',
  '/static/pwa/icon-512.png',
  '/static/pwa/icon-maskable-512.png',
  '/static/pwa/apple-touch-icon.png',
  '/static/pwa/favicon-32.png',
  '/static/schedule_10a.webp'
];

self.addEventListener('install', (event) => {
  event.waitUntil((async () => {
    const shell = await caches.open(SHELL_CACHE);
    await Promise.allSettled(
      PRECACHE_URLS.map((url) => shell.add(new Request(url, { cache: 'reload' })))
    );
    const runtime = await caches.open(RUNTIME_CACHE);
    await Promise.allSettled([
      runtime.add(new Request('https://cdn.tailwindcss.com/3.4.17', { mode: 'no-cors' })),
      runtime.add(new Request('https://telegram.org/js/telegram-web-app.js', { mode: 'no-cors' }))
    ]);
  })());
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil((async () => {
    const keys = await caches.keys();
    await Promise.all(
      keys.filter((k) => !VALID_CACHES.has(k)).map((k) => caches.delete(k))
    );
    await self.clients.claim();
    const clientsList = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    clientsList.forEach((client) => {
      try {
        client.postMessage({ type: 'SW_UPDATED', version: SW_VERSION });
      } catch (e) {}
    });
  })());
});

self.addEventListener('message', (event) => {
  const data = event.data || {};
  if (data.type === 'SKIP_WAITING') {
    self.skipWaiting();
    return;
  }
  if (data.type === 'CLEAR_PWA_CACHE') {
    event.waitUntil(
      Promise.all([caches.delete(API_CACHE), caches.delete(RUNTIME_CACHE)])
    );
  }
});

function isCacheableResponse(res) {
  return Boolean(res && (res.status === 200 || res.type === 'opaque'));
}

async function fetchWithTimeout(request, timeoutMs = 4500) {
  if (!timeoutMs || timeoutMs <= 0 || typeof AbortController === 'undefined') {
    return fetch(request);
  }
  const ctrl = new AbortController();
  const timer = setTimeout(() => {
    try { ctrl.abort(); } catch (e) {}
  }, timeoutMs);
  try {
    return await fetch(request, { signal: ctrl.signal });
  } finally {
    clearTimeout(timer);
  }
}

function buildColdStartWakeResponse() {
  const closeTag = '</scr' + 'ipt>';
  const html = `<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1"><title>ДЗ Портал • Запуск</title><style>body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#0d223b;color:#f4f7fb;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;text-align:center;padding:24px}.box{max-width:320px}.sp{width:34px;height:34px;border-radius:999px;border:3px solid rgba(56,189,248,.22);border-top-color:#38bdf8;margin:0 auto 14px;animation:spin .8s linear infinite}@keyframes spin{to{transform:rotate(360deg)}}h1{font-size:17px;margin:0 0 6px}p{font-size:13px;color:rgba(226,232,240,.75);margin:0 0 14px}button{border:0;border-radius:999px;padding:10px 18px;background:#2077cf;color:#fff;font-weight:700;font-size:13px;cursor:pointer}</style></head><body><div class="box"><div class="sp"></div><h1>Запускаем ДЗ Портал...</h1><p>Сервер просыпается после паузы. Страница откроется автоматически через пару секунд.</p><button onclick="location.reload()">Обновить сейчас</button></div><script>let t=0;async function poll(){t++;try{const r=await fetch('/',{cache:'no-store'});if(r&&r.ok){location.replace('/');return;}}catch(e){}if(t<25)setTimeout(poll,1800);}setTimeout(poll,1400);${closeTag}</body></html>`;
  return new Response(html, {
    status: 200,
    headers: {
      'Content-Type': 'text/html; charset=utf-8',
      'Cache-Control': 'no-store'
    }
  });
}

async function networkFirst(request, cacheName, fallbackKey = null, event = null, options = {}) {
  const isNav = Boolean(options.isNavigation);
  const cache = await caches.open(cacheName);
  const cached = (await cache.match(fallbackKey || request)) || (await caches.match(request));
  const timeoutMs = options.timeoutMs || (cached ? (isNav ? 2400 : 4000) : (isNav ? 7500 : 8000));

  try {
    const netPromise = fetchWithTimeout(request, timeoutMs).then((res) => {
      if (isCacheableResponse(res) && !res.redirected) {
        cache.put(fallbackKey || request, res.clone()).catch(() => {});
      }
      return res;
    });

    if (cached && event && event.waitUntil) {
      // Если сеть долгая, фоново всё равно догреваем кэш, пока пользователь уже видит UI
      const bgWake = fetch(request).then((res) => {
        if (isCacheableResponse(res) && !res.redirected) {
          cache.put(fallbackKey || request, res.clone()).catch(() => {});
        }
      }).catch(() => {});
      event.waitUntil(bgWake);
    }

    const res = await netPromise;
    // Не отдаём сырую 502/503/504 страницу прокси, если есть локальный кэш или экран автозапуска
    if (res && res.status >= 500) {
      if (cached) return cached;
      if (isNav) return buildColdStartWakeResponse();
    }
    return res;
  } catch (err) {
    if (cached) return cached;
    if (isNav) return buildColdStartWakeResponse();
    throw err;
  }
}

async function cacheFirst(request, cacheName) {
  const cache = await caches.open(cacheName);
  const cached = await cache.match(request);
  if (cached) return cached;
  const res = await fetch(request);
  if (isCacheableResponse(res) && !res.redirected) {
    cache.put(request, res.clone()).catch(() => {});
  }
  return res;
}

async function staleWhileRevalidate(request, cacheName, event, timeoutMs = 4000) {
  const cache = await caches.open(cacheName);
  const cached = await cache.match(request);
  const networkPromise = fetchWithTimeout(request, cached ? 6000 : timeoutMs)
    .then((res) => {
      if (isCacheableResponse(res) && (!res.redirected || res.type === 'opaque' || res.type === 'cors')) {
        cache.put(request, res.clone()).catch(() => {});
      }
      return res;
    })
    .catch(() => null);

  if (cached) {
    if (event && event.waitUntil) {
      event.waitUntil(networkPromise);
    }
    return cached;
  }
  const net = await networkPromise;
  if (net) return net;
  return new Response('', { status: 503, statusText: 'Offline' });
}

self.addEventListener('fetch', (event) => {
  const { request } = event;
  if (request.method !== 'GET') return;

  const url = new URL(request.url);
  if (url.protocol !== 'http:' && url.protocol !== 'https:') return;

  // 0. Авторизация, файловые загрузки, админ-аналитика и Range-запросы не перехватываются SW
  if (
    url.origin === self.location.origin &&
    (
      url.pathname === '/auth' ||
      url.pathname.startsWith('/api/auth/') ||
      url.pathname.startsWith('/api/admin/') ||
      url.pathname.startsWith('/api/moderation/') ||
      url.pathname.startsWith('/api/analytics/') ||
      url.pathname === '/api/app-version' ||
      url.pathname === '/api/user/sync' ||
      url.pathname.endsWith('/download') ||
      url.searchParams.get('download') === '1' ||
      request.headers.has('range')
    )
  ) {
    return;
  }

  // 1. HTML-навигация — Network-First с таймаутом и fallback на кэш (защита от 502/висящего cold-start)
  const isPageNavigation =
    (request.mode === 'navigate' && !url.pathname.startsWith('/api/') && !url.pathname.startsWith('/uploads/')) ||
    (url.origin === self.location.origin && url.pathname === '/');
  if (isPageNavigation) {
    event.respondWith(
      networkFirst(request, SHELL_CACHE, '/', event, { isNavigation: true }).catch(() => buildColdStartWakeResponse())
    );
    return;
  }

  // 2. Same-origin API и загруженные материалы
  if (url.origin === self.location.origin) {
    if (url.pathname.startsWith('/api/materials/') || url.pathname.startsWith('/uploads/')) {
      // Изображения и миниатюры с immutable ETag отдаются Cache-First за 0ms
      if (request.destination === 'image') {
        event.respondWith(
          cacheFirst(request, MEDIA_CACHE).catch(() =>
            new Response('', { status: 503, statusText: 'Offline' })
          )
        );
      } else {
        event.respondWith(
          networkFirst(request, MEDIA_CACHE, null, event, { timeoutMs: 8000 }).catch(() =>
            new Response('Материал недоступен оффлайн', { status: 503 })
          )
        );
      }
      return;
    }

    if (url.pathname.startsWith('/api/') || url.pathname === '/health' || url.pathname === '/ping') {
      event.respondWith(
        networkFirst(request, API_CACHE, null, event, { timeoutMs: 6500 }).catch(() => {
          if (url.pathname === '/api/status' || url.pathname === '/health' || url.pathname === '/ping') {
            return new Response(JSON.stringify({ status: 'offline', backend: 'cache' }), {
              status: 200,
              headers: { 'Content-Type': 'application/json; charset=utf-8' }
            });
          }
          return new Response(JSON.stringify({ detail: 'Offline', offline: true }), {
            status: 503,
            headers: { 'Content-Type': 'application/json; charset=utf-8' }
          });
        })
      );
      return;
    }

    if (
      url.pathname.startsWith('/static/') ||
      url.pathname === '/manifest.webmanifest' ||
      url.pathname === '/favicon.ico'
    ) {
      event.respondWith(staleWhileRevalidate(request, SHELL_CACHE, event));
      return;
    }
  }

  // 3. Внешние CDN (Tailwind, Google Fonts, Telegram WebApp SDK)
  if (
    url.hostname === 'fonts.googleapis.com' ||
    url.hostname === 'fonts.gstatic.com' ||
    url.hostname === 'cdn.tailwindcss.com'
  ) {
    event.respondWith(staleWhileRevalidate(request, RUNTIME_CACHE, event));
    return;
  }

  if (url.hostname === 'telegram.org') {
    event.respondWith(
      staleWhileRevalidate(request, RUNTIME_CACHE, event).catch(() =>
        new Response('', {
          status: 200,
          headers: { 'Content-Type': 'application/javascript; charset=utf-8' }
        })
      )
    );
  }
});
