import {createServer} from 'node:http';
import {readFile, readdir} from 'node:fs/promises';
import {resolve,extname,sep,join} from 'node:path';
import {chromium} from 'playwright';
import assert from 'node:assert/strict';
const root=resolve('dist-mock');
const types={'.html':'text/html','.js':'text/javascript','.css':'text/css','.svg':'image/svg+xml'};
const server=createServer(async(req,res)=>{
  try {
    const p=resolve(root,'.'+decodeURIComponent(new URL(req.url,'http://127.0.0.1').pathname));
    if(!p.startsWith(root+sep))throw Error('denied');
    const bytes=await readFile(p);res.writeHead(200,{'content-type':types[extname(p)]||'application/octet-stream'});res.end(bytes);
  } catch {res.writeHead(404);res.end();}
});
await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
const port=server.address().port;let browser;
try {
  browser=await chromium.launch({headless:true,...(process.env.CHROMIUM_PATH?{executablePath:process.env.CHROMIUM_PATH}:{}),args:['--no-sandbox']});
  const page=await browser.newPage({viewport:{width:1600,height:1000}});const errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  await page.goto(`http://127.0.0.1:${port}/editor/index.html?mock=1`,{waitUntil:'networkidle'});
  assert.equal(await page.locator('.rail .seat').count(),6);
  assert.equal(await page.locator('.react-flow__node').count(),9);
  assert.equal(await page.locator('.react-flow__edge').count(),5);
  assert.ok(await page.getByText('需要你 1').isVisible());assert.ok(await page.getByText('QA 1/2').isVisible());
  await page.getByLabel('搜索').fill('worker-a');assert.equal(await page.locator('.react-flow__node').count(),1);
  await page.getByLabel('搜索').fill('');
  await page.getByLabel('项目筛选').selectOption('A');assert.ok(await page.locator('.react-flow__node').count()<9);
  await page.getByLabel('项目筛选').selectOption('');
  await page.getByLabel('显示推断边').uncheck();assert.equal(await page.locator('.react-flow__edge').count(),4);
  await page.getByLabel('显示推断边').check();assert.equal(await page.locator('.react-flow__edge').count(),5);
  await page.getByRole('button',{name:'折叠项目 A'}).click();assert.ok(await page.locator('.react-flow__node').count()<9);await page.getByRole('button',{name:'展开项目 A'}).click();
  const slider=page.getByLabel('回放时间');const min=await slider.getAttribute('min');await slider.fill(min);assert.ok(await page.getByText('历史拓扑').isVisible());
  await page.waitForFunction(()=>document.querySelectorAll('.react-flow__node').length<9);
  assert.ok(await page.locator('.react-flow__node').count()<9);
  await page.getByRole('button',{name:'LIVE',exact:true}).click();
  assert.ok(await page.getByLabel('采集缺口带').getByRole('button').isVisible());
  await page.locator('.event').filter({hasText:'失败'}).click();assert.ok(await page.locator('.inspector').getByText('synthetic').isVisible());assert.ok(await page.locator('.inspector').getByText('e4',{exact:true}).isVisible());
  await page.getByLabel('采集缺口带').getByRole('button').click();assert.ok(await page.locator('.inspector').getByText('unknown',{exact:true}).isVisible());
  assert.deepEqual(errors,[]);
  const side=await browser.newPage({viewport:{width:380,height:900}});await side.goto(`http://127.0.0.1:${port}/panel/index.html?mock=1`,{waitUntil:'networkidle'});
  assert.equal(await side.locator('.capsule').count(),6);await side.getByRole('button',{name:'打开主区指挥台'}).click();assert.ok(await side.getByText(/手动打开/).isVisible());
  const assets=await readdir('dist/assets');
  const production=(await Promise.all(assets.filter(x=>x.endsWith('.js')).map(x=>readFile(join('dist/assets',x),'utf8')))).join('\n');
  for(const marker of ['fixture-v1','collector_stopped','worker-a · Worker A']) assert.ok(!production.includes(marker),`production fixture: ${marker}`);
  console.log('PASS: 10 browser checks: surfaces, filters, inference, fold, replay, gap, evidence, side panel, production fixture isolation.');
} finally {await browser?.close();await new Promise(resolve=>server.close(resolve));}
