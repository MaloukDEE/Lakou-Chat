const CACHE='lakou-shell-v7';
self.addEventListener('install',e=>e.waitUntil(caches.open(CACHE).then(c=>c.addAll(['/','/gid','/manifest.json','/icon-192.png','/icon-512.png'])).then(()=>self.skipWaiting())));
self.addEventListener('activate',e=>e.waitUntil(caches.keys().then(a=>Promise.all(a.filter(x=>x!==CACHE).map(x=>caches.delete(x)))).then(()=>self.clients.claim())));
self.addEventListener('fetch',e=>{
  const u=new URL(e.request.url);
  if(e.request.method!=='GET'||u.origin!==location.origin||u.pathname==='/events'||u.pathname==='/gif-search'||u.pathname.startsWith('/media/')||u.pathname.startsWith('/push'))return;
  e.respondWith(fetch(e.request).then(r=>{
    if(r.ok){const copy=r.clone();e.waitUntil(caches.open(CACHE).then(c=>c.put(e.request,copy)).catch(()=>{}))}
    return r;
  }).catch(async()=>{
    // An old worker may finish an in-flight cache write after activate cleanup.
    // Never let that resurrected cache supply this version's offline shell.
    const cache=await caches.open(CACHE);
    return await cache.match(e.request)||await cache.match('/');
  }));
});
self.addEventListener('push',e=>{let d={};try{d=e.data?e.data.json():{}}catch{d={body:e.data?.text()||'Nouvo mesaj nan Lakou'}};e.waitUntil((async()=>{const open=await self.clients.matchAll({type:'window',includeUncontrolled:true});if(open.some(c=>c.visibilityState==='visible')){for(const c of open)c.postMessage({type:'lakou-push',data:d});return}await self.registration.showNotification(d.title||'Nouvo mesaj nan Lakou',{body:d.body||'Gen yon nouvo mesaj.',icon:'/icon-192.png',badge:'/icon-192.png',tag:d.tag||'lakou',data:{url:d.url||'/'},renotify:true})})())});
self.addEventListener('notificationclick',e=>{e.notification.close();const dest=new URL(e.notification.data?.url||'/',self.location.origin).href;e.waitUntil(self.clients.matchAll({type:'window',includeUncontrolled:true}).then(async a=>{for(const c of a){if(new URL(c.url).origin===self.location.origin){if(c.navigate)await c.navigate(dest);return c.focus()}}return self.clients.openWindow(dest)}))});
