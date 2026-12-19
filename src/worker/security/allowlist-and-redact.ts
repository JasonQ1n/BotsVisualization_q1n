import { realpath, stat } from 'node:fs/promises';
import { execFile } from 'node:child_process';
import path from 'node:path';
import { promisify } from 'node:util';
const execFileAsync=promisify(execFile);
const DENY=/(?:^|[\\/])(?:keychains?|\.ssh|\.aws)(?:[\\/]|$)|(?:oauth|auth(?:entication|orization)?|credentials?|cookie|secret|token|\.keychain|\.pem|\.p12)/i;
const SECRET_KEY=/(?:password|passwd|secret|(?:access|refresh|auth|bearer)[_-]?token|^token$|authorization|cookie|credential|api[_-]?key|private[_-]?key|oauth)/i;
const SECRET_VALUE=/(bearer\s+)[A-Za-z0-9._~+\/-]+=*|((?:api[_-]?key|access[_-]?token|refresh[_-]?token|password|secret)\s*[:=]\s*)[^\s,;]+/ig;
export async function safeReadPath(candidate:string, roots:string[]):Promise<string> {
  if(!path.isAbsolute(candidate)||DENY.test(candidate)) throw new Error('路径被拒绝');
  const resolved=await realpath(candidate); if(DENY.test(resolved)) throw new Error('路径被拒绝');
  const allowed=await Promise.all(roots.map(async root=>realpath(root).catch(()=>'')));
  if(!allowed.some(root=>root && (resolved===root||resolved.startsWith(root+path.sep)))) throw new Error('路径不在白名单');
  if(!(await stat(resolved)).isFile()) throw new Error('只允许读取文件');
  return resolved;
}
export function redact(input:unknown, depth=0):unknown {
  if(depth>12) return '[深度限制]';
  if(typeof input==='string') return input.slice(0,4096).replace(SECRET_VALUE,(_m,a,b)=>(a||b)+'[已脱敏]');
  if(Array.isArray(input)) return input.slice(0,100).map(v=>redact(v,depth+1));
  if(input && typeof input==='object') return Object.fromEntries(Object.entries(input as Record<string,unknown>).slice(0,100).map(([k,v])=>[k,SECRET_KEY.test(k)?'[已脱敏]':redact(v,depth+1)]));
  if(typeof input==='number' && !Number.isFinite(input)) return null;
  return input;
}
// No generic command execution. Extend only after the exact local CLI behavior is verified.
const READ_COMMANDS:ReadonlyArray<readonly string[]>=[['bot','list','--json'],['worktree','ps','--json']];
export async function runReadOnlyCli(binary:string,args:string[]):Promise<string> {
  const resolved=await realpath(binary); const trusted=await Promise.all(['/usr/local/bin/orca','/opt/homebrew/bin/orca','/usr/bin/orca'].map(p=>realpath(p).catch(()=>''))); if(!trusted.includes(resolved)) throw new Error('仅允许可信路径中的 Orca CLI');
  if(!READ_COMMANDS.some(a=>a.length===args.length&&a.every((v,i)=>v===args[i]))) throw new Error('CLI 参数不在只读白名单');
  const {stdout}=await execFileAsync(resolved,args,{shell:false,timeout:2000,maxBuffer:1024*1024,encoding:'utf8',windowsHide:true});
  return stdout;
}
