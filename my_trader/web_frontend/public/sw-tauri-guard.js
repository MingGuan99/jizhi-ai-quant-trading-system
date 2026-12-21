// Tauri 桌面壳内的 Service Worker 自毁守卫。
//
// 背景：桌面端前端资产本就内嵌在 exe 里（tauri.localhost 自定义协议直读），
// workbox 预缓存反而会把 index.html + 全部 chunk 钉死在 WebView2 用户目录；
// 应用升级后旧 SW 仍从缓存回放旧前端 —— 2026-08-29 实测：新装 exe 的探测页
// 还在跑 08-12 的 SetupView（invoke 失败吞 null 后直读 .installs 崩溃）。
//
// 机制：web 模式（web_monitor / 分享页）hostname 不是 tauri.localhost，本守卫
// 不生效，PWA 行为不变。存量安装里已注册的旧 SW 会在 sw.js 更新检查时取到带
// 守卫的新 sw.js，激活即自毁：清空全部缓存 + 注销注册，后续导航直连内嵌资产。
if (self.location.hostname === 'tauri.localhost') {
  self.skipWaiting()
  self.addEventListener('activate', (event) => {
    event.waitUntil(
      (async () => {
        const keys = await caches.keys()
        await Promise.all(keys.map((key) => caches.delete(key)))
        await self.registration.unregister()
      })(),
    )
  })
}
