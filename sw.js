const CACHE='lakou-shell-v8';
self.addEventListener('install',e=>e.waitUntil(caches.open(CACHE).then(c=>c.addAll(['/','/gid','/manifest.json','/icon-192.png','/icon-512.png','/fonts/pjs-latin.woff2','/fonts/pjs-latin-ext.woff2','/emoji-data.js'])).then(()=>self.skipWaiting())));
self.addEventListener('activate',e=>e.waitUntil(caches.keys().then(a=>Promise.all(a.filter(x=>x!==CACHE).map(x=>caches.delete(x)))).then(()=>self.clients.claim())));
self.addEventListener('fetch',e=>{
  const u=new URL(e.request.url);
  if(e.request.method!=='GET'||u.origin!==location.origin||u.pathname==='/events'||u.pathname==='/gif-search'||u.pathname.startsWith('/media/')||u.pathname.startsWith('/push'))return;
  const network=fetch(e.request);
  // Extend the event synchronously; a worker may otherwise terminate while
  // the network response is being copied into the offline cache.
  e.waitUntil(network.then(r=>r.ok?caches.open(CACHE).then(c=>c.put(e.request,r.clone())):undefined).catch(()=>{}));
  e.respondWith(network.catch(async()=>{
    // Never use an old worker's cache; do not serve HTML as a missing font/script.
    const cache=await caches.open(CACHE),cached=await cache.match(e.request);
    if(cached)return cached;
    if(e.request.mode==='navigate'||u.pathname==='/')return await cache.match('/')||Response.error();
    return Response.error();
  }));
});
self.addEventListener('push',e=>{
  let d={};
  try{d=e.data?e.data.json():{}}catch{d={body:e.data?.text()||'Nouvo mesaj nan Lakou'}}
  e.waitUntil((async()=>{
    const open=await self.clients.matchAll({type:'window',includeUncontrolled:true});
    // On Firefox Android, screen-off tabs may remain visibilityState==='visible' while focused===false.
    const active=open.filter(c=>c.focused===true&&c.visibilityState==='visible');
    if(active.length){
      for(const c of active)c.postMessage({type:'lakou-push',data:d});
      return;
    }
    const title=d.title||'Nouvo mesaj nan Lakou';
    const baseOpts={body:d.body||'Gen yon nouvo mesaj.',icon:'/icon-192.png',tag:d.tag||'lakou',data:{url:d.url||'/'}};
    try{
      await self.registration.showNotification(title,{...baseOpts,badge:'/icon-192.png',renotify:true});
    }catch{
      await self.registration.showNotification(title,{body:baseOpts.body,data:baseOpts.data});
    }
  })());
});
self.addEventListener('notificationclick',e=>{e.notification.close();const dest=new URL(e.notification.data?.url||'/',self.location.origin).href;e.waitUntil(self.clients.matchAll({type:'window',includeUncontrolled:true}).then(async a=>{for(const c of a){if(new URL(c.url).origin===self.location.origin){if(c.navigate)await c.navigate(dest);return c.focus()}}return self.clients.openWindow(dest)}))});
