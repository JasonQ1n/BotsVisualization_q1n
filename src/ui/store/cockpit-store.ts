import { create } from 'zustand';
import type { IpcRequests, Snapshot } from '../../protocol';
interface OrcaBridge {
  plugin: {
    request: (name: string, input: unknown, opts?: unknown) => Promise<unknown>;
    on: (name: string, handler: (payload: {version: number}) => void) => {dispose: () => void};
  };
}
declare global { interface Window {orca?: OrcaBridge} }
interface CockpitState {
  snapshot: Snapshot | null; selected: string | null; error: string | null; busy: boolean;
  setSelected: (id: string | null) => void; refresh: () => Promise<void>; open: () => Promise<string>;
}
const mock = import.meta.env.VITE_BUILD_MOCK === '1' && new URLSearchParams(location.search).get('mock') === '1';
export const useCockpit = create<CockpitState>((set, get) => ({
  snapshot: null, selected: null, error: null, busy: false,
  setSelected: id => set({selected:id}),
  refresh: async () => {
    if (get().busy) return;
    set({busy:true});
    try {
      if (import.meta.env.VITE_BUILD_MOCK === '1' && mock) {
        const {syntheticSnapshot} = await import('../../../tests/fixtures/synthetic');
        set({snapshot:syntheticSnapshot(),error:null});
        return;
      }
      if (!window.orca) throw new Error('未连接 Orca；请在 Orca 主区打开此视图。');
      const data = await window.orca.plugin.request('snapshot.get', {}) as Snapshot;
      set({snapshot:data,error:null});
    } catch(e) { set({error:String(e)}); }
    finally { set({busy:false}); }
  },
  open: async () => {
    if (!window.orca) return '当前为浏览器预览，请在 Orca 中手动打开 .seatview 文件。';
    try { return (await window.orca.plugin.request('cockpit.open', {}) as IpcRequests['cockpit.open']['output']).reason; }
    catch { return '请在 Orca 中手动打开已批准的 .seatview 锚点文件。'; }
  },
}));
let started = false;
export function connect(view:'editor'|'panel') {
  if (started) return;
  started=true;
  void useCockpit.getState().refresh();
  if (!mock && window.orca) {
    const pulse=()=>void window.orca?.plugin.request('ui.heartbeat',{view,active_task:false}).catch(()=>{});
    pulse(); setInterval(pulse,5000);
    window.orca.plugin.on('snapshot.changed',({version})=>{
      if(version!==useCockpit.getState().snapshot?.version) void useCockpit.getState().refresh();
    });
    setInterval(()=>void useCockpit.getState().refresh(),15000);
  }
}
