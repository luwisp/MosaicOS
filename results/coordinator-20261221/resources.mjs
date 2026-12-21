import { createRequire } from 'node:module'
import { spawn } from 'node:child_process'
import { createInterface } from 'node:readline'
import { once } from 'node:events'
import { resolve } from 'node:path'
import { writeFile } from 'node:fs/promises'
const {chromium} = createRequire(resolve('mosaic-gui/package.json'))('playwright-core')
const w=process.env.W||'.'
const browser=await chromium.launch({executablePath:process.env.CHROMIUM_PATH||undefined})
const service=spawn(process.env.PYTHON||'python',['-m','mosaic-gui.tests.service'],{stdio:['pipe','pipe','inherit'],env:{...process.env,MOSAIC_COORDINATOR_NO_LLM:'1'}})
const end=once(service,'close')
const page=await browser.newPage({viewport:{width:1280,height:720}})
const history=[]
page.on('pageerror',e=>history.push({error:e.message}))
page.on('response',r=>{if(r.url().includes('/nodes/')&&r.request().method()!='GET')history.push({path:new URL(r.url()).pathname,status:r.status(),method:r.request().method()})})
page.setDefaultTimeout(8000)
const click=async name=>page.getByRole('button',{name,exact:true}).first().click()
const shot=async name=>page.screenshot({path:w+'/'+name+'.png',fullPage:true})
try{
 const input=createInterface({input:service.stdout})[Symbol.asyncIterator]()
 const cfg=JSON.parse((await input.next()).value)
 await page.goto(cfg.b)
 await page.getByPlaceholder('MOSAIC_TOKEN').fill(cfg.token)
 await page.getByPlaceholder('MOSAIC_ADMIN_TOKEN').fill(cfg.admin)
 await click('进入控制台')
 await click('系统资源')
 await click('接入 Agent')
 await page.getByLabel('所属服务器').selectOption('c')
 await page.getByLabel('运行类型').selectOption('mock')
 await page.getByLabel('Agent 名称').fill('qawriter')
 await page.getByLabel('能力标签').fill('report,writing')
 await page.getByLabel('能力描述').fill('独立验收用例')
 await click('接入并启动')
 const entry=page.locator('.co-branch button').filter({hasText:'qawriter'})
 await entry.click()
 await page.locator('.co-detail').getByText('独立验收用例').waitFor()
 await shot('create')
 await click('编辑')
 await page.getByLabel('能力描述').fill('已修改说明')
 await click('保存修改')
 await page.locator('.co-detail').getByText('已修改说明').waitFor()
 const uri=async()=>page.locator('.co-detail p').filter({hasText:'mosaic://c/qawriter#'}).innerText()
 const old=await uri()
 await click('重启')
 await page.waitForTimeout(3000)
 history.push({retainedSelection:await page.locator('.co-detail').getByText('重启').isVisible()})
 await entry.click()
 await page.waitForFunction(old=>document.querySelector('.co-detail')?.innerText.includes('mosaic://c/qawriter#')&&!document.querySelector('.co-detail').innerText.includes(old),old)
 history.push({changedInstance:old!==await uri()})
 await shot('restart')
 page.once('dialog',d=>d.accept())
 await click('移除')
 await entry.waitFor({state:'detached'})
 await shot('removed')
 history.push({removed:true})
}catch(e){await shot('ui-issue');console.error(e.message.slice(0,250));process.exitCode=1}
finally{console.log(history);await writeFile(w+'/ui-log.json',JSON.stringify(history,null,2));service.stdin.end();await browser.close();await end}
