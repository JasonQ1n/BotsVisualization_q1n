import { build } from 'esbuild';
import { build as viteBuild } from 'vite';
import { rm, mkdir, cp, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
const dir = process.env.VITE_BUILD_MOCK === '1' ? 'dist-mock' : 'dist';
await rm(dir, { recursive:true, force:true });
await mkdir(dir, { recursive:true });
await build({ entryPoints:['src/worker/index.ts'], bundle:true, platform:'node', format:'esm', target:'node22', outfile:path.join(dir,'worker.mjs'), sourcemap:false, packages:'external' });
await viteBuild();
for (const name of ['editor','panel']) {
  const from = path.join(dir,'src','ui',name,'index.html');
  const html = await readFile(from, 'utf8');
  await mkdir(path.join(dir,name), {recursive:true});
  // Vite uses ../../../assets from its nested HTML location; relocate to dist/<surface>/.
  await writeFile(path.join(dir,name,'index.html'), html.replaceAll('../../../assets/', '../assets/'));
}
await rm(path.join(dir,'src'), {recursive:true,force:true});
console.log(`Built worker and local HTML surfaces in ${dir}/.`);
