import { readFile } from 'node:fs/promises';
import { safeReadPath } from '../security/allowlist-and-redact';
export interface RouteHint { seat:string; value:string; }
const SECRET=/(?:access[_-]?token|refresh[_-]?token|auth[_-]?token|oauth|password|secret|credential|api[_-]?key|bearer\s+|private[_-]?key)/i;
// This intentionally supports only an approved minimal KEY=VALUE subset. It never guesses seat identity.
export async function readRouteHints(file:string,roots:string[]):Promise<RouteHint[]> {
 const path=await safeReadPath(file,roots);if(!path.endsWith('/routes.conf'))throw new Error('仅允许 routes.conf');
 const text=await readFile(path,'utf8');if(Buffer.byteLength(text)>65536||SECRET.test(text))throw new Error('路由配置不符合安全策略');
 const hints:RouteHint[]=[];
 for(const raw of text.split(/\r?\n/)){const line=raw.trim();if(!line||line.startsWith('#'))continue;
  const match=/^(worker-a|worker-b|qa|scout)\.route\s*=\s*([\w.:-]{1,160})$/.exec(line);if(!match)throw new Error('路由配置格式未获批准');hints.push({seat:match[1],value:match[2]});}
 return hints;
}
