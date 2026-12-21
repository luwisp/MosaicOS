import assert from 'node:assert/strict'
import {spawn} from 'node:child_process'
import {once} from 'node:events'
import {createInterface} from 'node:readline'
import {readFile,writeFile,mkdir} from 'node:fs/promises'
import {createHash} from 'node:crypto'
import {chromium} from 'playwright-core'

const hash=bytes=>createHash('sha256').update(bytes).digest('hex')
const out=process.env.MOSAIC_SCREENSHOTS
const browser=await chromium.launch({executablePath:process.env.CHROMIUM_PATH||undefined})
const results=[]
async function run(width,height) {
  const fixture=spawn(process.env.PYTHON||'python3',['-m','mosaic-gui.tests.service'],{cwd:'..',stdio:['pipe','pipe','inherit']})
  const closed=once(fixture,'close')
  const feed=createInterface({input:fixture.stdout})[Symbol.asyncIterator]()
  async function control(command){
    if(command) fixture.stdin.write(command+'\n')
    const reply=await feed.next()
    assert(!reply.done,'fixture stopped')
    return JSON.parse(reply.value)
  }
  const page=await browser.newPage({viewport:{width,height}})
  page.setDefaultTimeout(14000)
  const failures=[]
  const requests=[]
  const resumes=[]
  const evidence={width,height,runs:[],downloads:[],resumes,failures,screenshots:[]}
  try {
    const config=await control()
    const sensitive=s=>s.includes(config.token)||s.includes(config.admin)
    page.on('pageerror',e=>failures.push(sensitive(e.message)?'secret in error':e.message))
    page.on('console',msg=>{if(msg.type()==='error'||sensitive(msg.text())) failures.push(sensitive(msg.text())?'secret in console':msg.text())})
    page.on('request',req=>{
      if(sensitive(req.url()))failures.push('secret in URL')
      const path=new URL(req.url()).pathname
      if(path.startsWith('/hub/v1/runs/')&&path.endsWith('/events')&&req.headers()['last-event-id'])resumes.push({path,after:req.headers()['last-event-id']})
      if(req.method()==='POST'&&path.startsWith('/hub/v1/'))requests.push({path,body:req.postDataJSON()})
    })
    // Cut only the first actual run stream after a full SSE record, without generating events.
    await page.addInitScript(()=>{
      const native=window.fetch.bind(window)
      let remaining=1
      window.fetch=async(input,init)=>{
        const response=await native(input,init)
        if(!remaining||!String(input).match(/\/runs\/[^/]+\/events$/)||!response.ok||!response.body)return response
        remaining--
        let buffer=''
        const stream=response.body.pipeThrough(new TransformStream({transform(chunk,controller){
          controller.enqueue(chunk)
          buffer+=new TextDecoder().decode(chunk)
          if(buffer.includes('\n\n'))controller.terminate()
        }}))
        return new Response(stream,{status:response.status,headers:response.headers})
      }
    })
    const button=name=>page.getByRole('button',{name,exact:true})
    const label=name=>page.getByLabel(name,{exact:true})
    const text=s=>page.getByText(s,{exact:true}).first()
    const status=s=>page.locator('.run-title .state').filter({hasText:s}).waitFor()
    const home=async()=>{await button('离线自检').click();await label('任务目标').waitFor()}
    const login=async(admin=true)=>{
      await page.goto(config.b + '?demo=legacy')
      await page.getByPlaceholder('MOSAIC_TOKEN').fill(config.token)
      if(admin)await page.getByPlaceholder('MOSAIC_ADMIN_TOKEN').fill(config.admin)
      await button('进入控制台').click()
      await text('规则模式').waitFor()
    }
    const shot=async name=>{
      assert(!sensitive(await page.locator('body').innerText()))
      const widths=await page.evaluate(()=>[document.documentElement.scrollWidth,...[...document.querySelectorAll('dialog[open]')].filter(d=>d.scrollWidth>d.clientWidth+1).map(d=>d.scrollWidth)])
      assert.deepEqual(widths,[width],name+' overflow')
      if(!out)return
      const file=width+'-'+name+'.png'
      await page.screenshot({path:out+'/'+file,fullPage:true,animations:'disabled'})
      evidence.screenshots.push(file)
    }
    const read=async()=>{
      const rid=page.url().split('/').at(-1)
      const res=await page.request.get(config.b+'/hub/v1/runs/'+rid,{headers:{Authorization:'Bearer '+config.token}})
      assert.equal(res.status(),200)
      const run=await res.json()
      assert.equal(run.schema_version,2)
      assert.equal(run.planner,'G1')
      assert.equal(run.usage.model_calls,0)
      assert(!sensitive(JSON.stringify(run)))
      const seq=run.events.map(event=>event.seq)
      assert.deepEqual(seq,Array.from({length:run.version},(_,i)=>i+1))
      evidence.runs.push({id:rid,state:run.state,revision:run.plan_rev,events:seq,usage:run.usage,error:run.error,plan_hash:run.plan_hash,steps:run.steps.map(s=>[s.id,s.tool,s.node,s.state,s.decision_id]),artifacts:run.artifacts})
      return run
    }
    const download=async name=>{
      const pending=page.waitForEvent('download')
      await button(name).click()
      const stream=await pending
      const bytes=await readFile(await stream.path())
      assert(!sensitive(bytes.toString()))
      return {name:stream.suggestedFilename(),bytes,sha256:hash(bytes)}
    }
    const checkFile=async r=>{
      const file=await download('下载')
      assert.equal(file.name,r.artifacts[0].name)
      assert.equal(file.sha256,r.artifacts[0].sha256)
      evidence.downloads.push({name:file.name,sha256:file.sha256})
      return JSON.parse(file.bytes)
    }
    await login(false)
    assert(await button('只读账户').isDisabled())
    assert(await button('添加数据').isDisabled())
    const denied=await page.request.post(config.b+'/hub/v1/goals',{headers:{Authorization:'Bearer '+config.token},data:{goal:'求和',request_id:'viewer'}})
    assert.equal(denied.status(),403)
    evidence.viewerStatus=denied.status()
    await button('退出登录').click()
    await login()
    await button('示例库').click()
    await button('导入两地订单和留言').click()
    await page.locator('.file-tag').nth(3).waitFor()
    const sample=await label('任务目标').inputValue()
    await shot('goal')
    await label('任务目标').fill('合并订单，按最新版本汇总收入，生成可下载的报告。')
    await button('先看计划').click()
    await status('待确认')
    const first=await read()
    assert(!first.steps.some(s=>s.tool==='orders.refunds'))
    assert.equal(first.usage.tool_calls,0)
    assert.equal(requests.filter(r=>r.path.endsWith('/goals')).length,1)
    assert.deepEqual(Object.keys(requests.find(r=>r.path.endsWith('/goals')).body).sort(),['asset_ids','goal','mode','request_id'])
    await button('修改计划').click()
    await page.getByRole('dialog').getByRole('textbox').fill(sample)
    await button('生成新计划').click()
    await page.locator('.revision-change').waitFor()
    const second=await read()
    assert.equal(second.plan_rev,first.plan_rev+1)
    assert(second.steps.some(s=>s.tool==='orders.refunds'))
    assert(second.steps.some(s=>s.tool==='text.top'))
    await label('计划版本').selectOption('1')
    assert.equal(await button('开始执行').count(),0)
    assert.equal(await button('取消任务').count(),0)
    await label('计划版本').selectOption('2')
    await button('步骤列表').focus()
    await page.keyboard.press('Enter')
    const step=page.locator('.step-list button').first()
    await step.focus()
    await page.keyboard.press('Enter')
    if(width<760){
      await page.getByRole('dialog',{name:'步骤详情'}).waitFor()
      await shot('drawer')
      await page.keyboard.press('Escape')
      await page.getByRole('dialog').waitFor({state:'detached'})
      assert(await step.evaluate(el=>el===document.activeElement))
    }else await button('执行图').click()
    await shot('preview')
    if(!resumes.length)await page.waitForRequest(req=>req.url().endsWith('/events')&&!!req.headers()['last-event-id'],{timeout:3000}).catch(()=>{})
    assert(resumes.some(r=>r.path.endsWith(first.run_id+'/events')&&+r.after>0),'missing SSE resume')
    await button('开始执行').dblclick()
    await status('完成')
    assert.equal(requests.filter(r=>r.path.endsWith('/start')).length,1)
    const finished=await read()
    const report=await checkFile(finished)
    assert.deepEqual(report,{totals:{count:3,unit:'分',totals:{北京:150,广州:60}},refunds:['gu-8'],top:[['退款',3],['发票',2]]})
    assert(finished.steps.every(s=>s.state==='passed'))
    await page.reload()
    await status('完成')
    const uiSeq=await page.locator('.timeline details').evaluateAll(rows=>rows.map(r=>Number(r.dataset.seq)).reverse())
    assert.deepEqual(uiSeq,finished.events.map(e=>e.seq))
    await button('调度详情').click()
    await page.locator('.lane-head').first().click()
    await shot('lanes')
    const record=await download('导出回放')
    await home()
    await label('打开回放文件').setInputFiles({name:'replay.json',mimeType:'application/json',buffer:record.bytes})
    await label('回放事件').waitFor()
    assert.equal(await button('下载').count(),0)
    await button('调度详情').click()
    assert.equal(await page.locator('.lane-row').count(),finished.steps.length)
    await button('返回工作台').click()
    console.log('PASS',width,'preview, revisions, keyboard, SSE, file content and offline snapshot')

    await label('任务目标').fill('计算整数总和，只告诉我答案。')
    await label('任务目标').press('Control+Enter')
    await status('待补充')
    assert.equal((await read()).error.code,'NEEDS_INPUT')
    await button('补充输入').click()
    await button('添加数据').click()
    await button('上传或粘贴').click()
    await label('上传文件').setInputFiles({name:'integers.json',mimeType:'application/json',buffer:Buffer.from('[2,-1,30]')})
    await button('保存并选中').click()
    await page.locator('.file-list button[aria-pressed=true]').waitFor()
    await button('确认选择').click()
    await button('生成新计划').click()
    await status('完成')
    const clarified=await read()
    assert.deepEqual(clarified.answer,{sum:31})
    assert.equal(clarified.assets[0].transfer,false)
    assert.equal(clarified.artifacts.length,0)
    await shot('answer')

    for(const approve of [false,true]){
      await home()
      await button('添加数据').click()
      await page.locator('.file-list button').filter({hasText:'integers.json'}).click()
      await button('确认选择').click()
      await label('任务目标').fill('求整数总和，在共享目录新建报告。')
      await label('允许共享新建').check()
      const name=approve?'approved.json':'denied.json'
      await label('共享文件名').fill(name)
      await button('开始执行').click()
      await status('待审批')
      const waiting=await read()
      assert.equal(waiting.approval.target,name)
      const banner=await page.locator('.run-approval').innerText()
      assert(banner.includes(waiting.approval.sha256)&&banner.includes(name)&&banner.includes('禁止覆盖'))
      assert.deepEqual(await control('files'),{})
      if(approve)await shot('approval')
      await button(approve?'批准发布':'拒绝发布').focus()
      await page.keyboard.press('Enter')
      await status(approve?'完成':'失败')
      const result=await read()
      const files=await control('files')
      if(approve) {
        const data=await checkFile(result)
        assert.deepEqual(data,{sum:31})
        assert.deepEqual(files,{[name]:result.artifacts[0].sha256})
        evidence.shared=files
      }else{
        assert.equal(result.error.code,'DENIED')
        assert.equal(result.artifacts.length,0)
        assert.deepEqual(files,{})
      }
    }
    console.log('PASS',width,'clarify, file upload, denial, shared approval and readback')

    await home()
    await button('添加数据').click()
    await page.locator('.file-list button').filter({hasText:'南区订单.json'}).click()
    await button('确认选择').click()
    await label('任务目标').fill('汇总各地区收入，直接回答。')
    await button('先看计划').click()
    await status('待确认')
    await control('offline')
    await button('开始执行').click()
    await page.locator('.goal-detail').getByText(/NODE_OFFLINE|节点离线/).first().waitFor()
    const offline=await read()
    assert(offline.steps.some(s=>s.reason==='NODE_OFFLINE'))
    await shot('blocked')
    await button('取消任务').click()
    await button('确认取消').click()
    await status('已取消')
    await read()
    await control('online')
    for (const label of ['旧版任务', '旧版设备', '实验']) {
      assert.equal(await button(label).count(), 0)
    }
    assert.deepEqual(failures,[])
    results.push(evidence)
    console.log('PASS',width,'offline diagnosis, cancellation, no overflow or leaked credentials')
  }catch(error){
    console.error('Failure at',width,(await page.locator('body').innerText()).slice(0,900),failures)
    throw error
  }finally{
    fixture.stdin.end()
    await page.close()
    const [status]=await closed
    assert.equal(status,0)
  }
}
try{
  if(out)await mkdir(out,{recursive:true})
  for(const [width,height] of [[1440,900],[1280,720],[390,844]]){
    if(process.env.WIDTH&&process.env.WIDTH!==String(width))continue
    await run(width,height)
    if(out)await writeFile(out+'/evidence.json',JSON.stringify(results,null,2)+'\n')
  }
}finally{
  await browser.close()
}
