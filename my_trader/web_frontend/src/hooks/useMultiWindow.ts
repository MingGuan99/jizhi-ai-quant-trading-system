import { useCallback, useEffect } from 'react';
// P2-2 修复 (2026-07-22): 改走 lib/tauri.ts 统一桥, 浏览器中 invoke 返回 null 静默降级,
// 不再静态 import @tauri-apps/api/core 绕过桥 (旧实现浏览器加载即抛 module resolve 错误).
import { getIsTauri, invoke, invokeRequired } from '@/lib/tauri';

const INSTRUMENT_SYNC_CHANNEL = 'hx-instrument-sync';

// R39-04：sibling 窗口通过 BroadcastChannel 传来的 instrumentId 必须先做模式校验后再下发，
// 否则一个被污染的同源窗口能往主窗口注入任意字符串作为 selectedInstrument（污染 store / 路径段）。
// 合规 instrument id 形如 "600519.SH" / "rb2510" / "IF2509"：限 ASCII 字母 / 数字 / 点 / 下划线，长度 2..32。
// F-014 (2026-08-16): 导出供 useUrlInstrument 复用 —— 旧实现两处各自维护不同口径的正则，
// useUrlInstrument 只认 6 位+2 字母，期货/非标准代码的子窗口 URL 联动失效。
export const INSTRUMENT_ID_RE = /^[A-Z0-9][A-Z0-9._]{1,31}$/i;

/**
 * R-P1-1: 打开子窗；成功返回 true，失败返回 false（不吞错为假成功）。
 * 浏览器环境直接 false，由调用方决定页内回退。
 */
export async function openChildWindow(
  label: string,
  url: string,
  title: string,
  width?: number,
  height?: number,
): Promise<boolean> {
  if (!getIsTauri()) return false
  try {
    await invokeRequired('open_window', { label, url, title, width, height })
    return true
  } catch (err) {
    if (import.meta.env.DEV) console.error('[multiwindow] open_window failed', err)
    return false
  }
}

export async function closeChildWindow(label: string): Promise<void> {
  try {
    await invoke('close_window', { label });
  } catch {
    if (import.meta.env.DEV) console.error('[multiwindow] close_window failed')
  }
}

export async function listWindows(): Promise<string[]> {
  try {
    // P2-2 修复: lib/tauri invoke 返回 T | null (浏览器降级为 null), 这里兜底为 ['main']
    return (await invoke<string[]>('list_windows')) ?? ['main'];
  } catch {
    return ['main'];
  }
}

// F-023 (2026-08-16): 常驻 channel —— 旧实现每次广播 new BroadcastChannel → post → 立即
// close()，postMessage 为异步分发，立即销毁通道存在消息未投递即丢的风险（与
// useInstrumentSync 的 effect 生命周期常驻 channel 不对称）。
let _instrumentSyncBc: BroadcastChannel | null = null;

export function broadcastInstrumentChange(instrumentId: string) {
  try {
    if (typeof BroadcastChannel === 'undefined') return
    if (!_instrumentSyncBc) {
      _instrumentSyncBc = new BroadcastChannel(INSTRUMENT_SYNC_CHANNEL);
    }
    _instrumentSyncBc.postMessage(JSON.stringify({ kind: 'change', instrumentId, source: window.location.href }));
  } catch {
    // BroadcastChannel not available
  }
}

export function useMultiWindow() {
  const openViewInNewWindow = useCallback(async (
    view: string,
    instrumentId?: string,
  ) => {
    const label = `child-${view}-${Date.now()}`;
    let url = `/?view=${view}`;
    if (instrumentId) {
      url += `&inst=${encodeURIComponent(instrumentId)}`;
    }
    const title = instrumentId
      ? `${instrumentId} - ${view}`
      : view;
    await openChildWindow(label, url, title, 1400, 900);
  }, []);

  return { openViewInNewWindow, closeChildWindow, listWindows, broadcastInstrumentChange };
}

export function useInstrumentSync(
  onInstrumentChange: (instrumentId: string) => void,
  getCurrentInstrumentId?: () => string | null | undefined,
) {
  useEffect(() => {
    let bc: BroadcastChannel | null = null;
    // F-015 (2026-08-16): 挂载时的 request_current 会被**所有**窗口应答，旧实现逐个应用
    // → 最后响应的窗口覆盖先前的，新窗口初始选中标的随机。改为只接受首个 current 应答。
    let currentAccepted = false;
    try {
      bc = new BroadcastChannel(INSTRUMENT_SYNC_CHANNEL);
      bc.onmessage = (event) => {
        try {
          const data = JSON.parse(event.data);
          // R40-02 扩展: 区分 kind 字段
          //   - { kind: 'change', instrumentId }: 主窗口推送的 instrument 变更
          //   - { kind: 'request_current' }: 子窗口挂载时请求所有窗口回传当前 instrument
          //   - { kind: 'current', instrumentId }: 回应 request_current,带当前 instrument
          if (data?.kind === 'change' && typeof data.instrumentId === 'string' && INSTRUMENT_ID_RE.test(data.instrumentId)) {
            onInstrumentChange(data.instrumentId);
          } else if (data?.kind === 'request_current' && getCurrentInstrumentId) {
            const current = getCurrentInstrumentId();
            if (current && INSTRUMENT_ID_RE.test(current)) {
              try {
                bc?.postMessage(JSON.stringify({ kind: 'current', instrumentId: current }));
              } catch { /* noop */ }
            }
          } else if (data?.kind === 'current' && typeof data.instrumentId === 'string' && INSTRUMENT_ID_RE.test(data.instrumentId)) {
            // 收到其它窗口回传的 current,用于子窗口初始化
            if (currentAccepted) return;
            currentAccepted = true;
            onInstrumentChange(data.instrumentId);
          }
        } catch {
          // ignore malformed messages
        }
      };
      // 挂载时主动 request_current,主窗口会回 { kind: 'current', ... }
      try {
        bc.postMessage(JSON.stringify({ kind: 'request_current', source: window.location.href }));
      } catch { /* noop */ }
    } catch {
      // BroadcastChannel not available
    }
    return () => {
      bc?.close();
    };
  }, [onInstrumentChange, getCurrentInstrumentId]);
}
