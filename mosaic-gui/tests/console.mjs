import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { chromium } from 'playwright-core'

// The Python fixture owns the disposable SQLite stores and the Core process.
const fixture = spawn(process.env.PYTHON || 'python3', ['-m', 'mosaic-gui.tests.service'], {
  cwd: '..',
  stdio: ['pipe', 'pipe', 'inherit'],
})
const closed = once(fixture, 'close')
const feed = createInterface({ input: fixture.stdout })[Symbol.asyncIterator]()
async function control(command) {
  if (command) fixture.stdin.write(command + '\n')
  const reply = await feed.next()
  if (reply.done) throw new Error('The acceptance cluster exited before responding')
  return JSON.parse(reply.value)
}

let browser
try {
  const config = await control()
  browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH || undefined })
  const page = await browser.newPage({ viewport: { width: 1380, height: 900 } })
  page.setDefaultTimeout(11000)
  const errors = []
  const requests = []
  page.on('pageerror', (error) => errors.push(error.message))
  page.on('request', (r) => {
    const url = new URL(r.url())
    if (url.href.includes(config.token) || url.href.includes(config.admin)) errors.push('token in URL')
    if (url.pathname === '/v1/acp') requests.push(r.postDataJSON())
  })
  const button = (name) => page.getByRole('button', { name, exact: true })
  const label = (name) => page.getByLabel(name)
  const text = (value) => page.getByText(value, { exact: true }).first()
  const tab = async (name) => {
    if (name === '任务工作台') return button('离线自检').click()
    if (!(await page.locator('nav.management').count())) await page.locator('.bar nav button').filter({hasText:'系统管理'}).click()
    return page.locator('nav.management button').filter({ hasText: name }).click()
  }
  const shipping = async () => {
    await button('示例库').click()
    await button('函数修复 · 运费服务').click()
  }
  const agent = (path) => page.locator('aside button[title^="mosaic://' + path + '#"]').click()
  const send = async (msg) => {
    await page.locator('.composer textarea').fill(msg)
    await button('发送').click()
  }
  async function login(url, admin = true) {
    await page.goto(new URL('?demo=legacy', url).href)
    await page.getByPlaceholder('MOSAIC_TOKEN').fill(config.token)
    if (admin) await page.getByPlaceholder('MOSAIC_ADMIN_TOKEN').fill(config.admin)
    await button('进入控制台').click()
    await tab('集群监控')
    await button('挂起 c/test').waitFor()
  }

  const shot = async (name) => {
    if (process.env.MOSAIC_SCREENSHOTS) {
      await page.screenshot({ path: process.env.MOSAIC_SCREENSHOTS + '/' + name + '.png', fullPage: true })
    }
  }
  const checkWidths = async () => {
    for (const width of [1366, 1024, 390, 320]) {
      await page.setViewportSize({ width, height: 768 })
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width)
    }
    await page.setViewportSize({ width: 1366, height: 768 })
  }
  await login(config.b, false)
  await tab('任务工作台')
  assert(await button('只读账户').isDisabled())
  await tab('集群监控')
  assert(await button('挂起 c/test').isDisabled())
  await button('退出登录').click()
  await login(config.b)
  await page.reload()
  await button('挂起 c/test').click()
  await text('SUSPENDED').waitFor()
  await button('恢复 c/test').click()
  await page.waitForFunction(() => !document.querySelector('[aria-label="挂起 c/test"]').disabled)
  await button('终止 b/bob').click()
  await button('确认终止').click()
  await text('TERMINATED').waitFor()
  await button('重启 b/bob').click()
  await button('确认重启').click()
  await text('TERMINATED').waitFor({ state: 'detached' })
  console.log('PASS access roles, reload and local/remote process controls')

  await tab('任务工作台')
  await shipping()
  await button('填入示例').click()
  await checkWidths()
  await page.locator('.toast').waitFor({state:'hidden'})
  await page.locator('h1').first().click()
  await shot('home')
  await button('提交任务').click()
  await button('批准发布').waitFor()
  const rid = new URL(page.url()).hash.split('/').pop()
  await page.reload()
  await button('批准发布').waitFor()
  assert.equal(await page.locator('.plan-graph button').count(), 7)
  await page.locator('.plan-graph button[title=reproduce]').click()
  await page.locator('.step-evidence pre').first().filter({ hasText: 'returncode' }).waitFor()
  await checkWidths()
  await shot('gate')
  await button('批准发布').focus()
  await page.keyboard.press('Enter')
  await text('成功').waitFor()
  await shot('run')
  const save = page.waitForEvent('download')
  await button('下载').click()
  const file = await save
  assert.equal(file.suggestedFilename(), 'shipping.py')
  const archive = page.waitForEvent('download')
  await button('导出回放').click()
  const record = await archive
  await button('查看步骤派发').click()
  await page.locator('.dispatch-list tbody tr').first().waitFor()
  await checkWidths()
  await button('清除筛选').click()
  await shot('dispatch')
  await tab('任务工作台')
  await label('打开回放文件').setInputFiles(await record.path())
  await button('播放').click()
  await button('暂停').click()
  await button('返回工作台').click()
  const check = await page.request.get(config.b + '/hub/v1/runs/' + rid, {
    headers: { authorization: 'Bearer ' + config.token },
  })
  const saved = await check.json()
  assert.equal(saved.state, 'succeeded')
  assert.equal(new Set(saved.events.map((e) => e.seq)).size, saved.events.length)
  console.log('PASS task plan, reload, keyboard approval, scheduling, artifact and replay')
  await shipping()
  await button('填入示例').click()
  await button('提交任务').click()
  await button('拒绝发布').click()
  await text('失败').waitFor()
  await text('DENIED').waitFor()
  await tab('任务工作台')
  await shipping()
  await button('填入示例').click()
  await button('提交任务').click()
  await button('拒绝发布').waitFor()
  await button('取消任务').click()
  await button('确认取消').click()
  await page.locator('.run-title').getByText('已取消').waitFor()
  console.log('PASS run rejection and cancellation')
  await tab('任务工作台')
  await shipping()
  await label('工作区').selectOption('sum-demo')
  await button('填入示例').click()
  await button('提交任务').click()
  await button('批准发布').waitFor()
  await control('crash')
  await page.locator('.banner').filter({ hasText: 'DEGRADED_LOCAL' }).waitFor()
  await control('recover')
  await button('继续执行').click()
  await button('批准发布').click()
  await text('成功').waitFor()
  await text('result.json').waitFor()
  console.log('PASS sum workflow resumed after Core crash')
  await tab('任务工作台')
  await shipping()
  await label('工作区').selectOption('numbers')
  await button('填入示例').click()
  await label('两端输入').fill('{"b":[1,2],"c":[3,4]}')
  await button('提交任务').click()
  await button('批准发布').waitFor()
  await button('批准发布').click()
  await text('成功').waitFor()
  await checkWidths()
  console.log('PASS editable inputs')
  await tab('会话控制台')
  await agent('c/test')
  await button('任务参数').click()
  await page.getByLabel('步骤数').fill('3')
  await page.getByLabel('每步延迟').fill('600')
  await page.getByLabel('转发到').selectOption({ label: 'd/edge' })
  await send('integration')
  await page.locator('progress[value="1"]').waitFor()
  await page.locator('pre.output').filter({ hasText: 'integration' }).waitFor()
  await page.locator('details.chain').waitFor()
  await page.locator('details.chain summary').first().click()
  await page.locator('details.chain[open]').waitFor({ state: 'hidden' })
  await page.locator('details.chain summary').first().click()
  await page.locator('details.chain').getByText('completed', { exact: true }).waitFor()
  await send('cancel')
  await button('取消任务').first().click()
  await text('canceled').waitFor()
  console.log('PASS ACP prompt, checkpoints, nested IPC, streamed output and cancellation')

  await agent('c/shell')
  await send('["echo","remote approved"]')
  await page.getByRole('dialog').locator('pre').filter({ hasText: 'remote approved' }).waitFor()
  await button('批准').click()
  await text('remote approved').waitFor()
  await send('["echo","remote denied"]')
  await button('拒绝').click()
  await text('DENIED').waitFor()
  await tab('审批中心')
  await page.locator('summary').filter({ hasText: 'approval_decided' }).first().waitFor()
  const choices = requests.filter((row) => row.result).map((row) => row.result.outcome.optionId)
  assert.deepEqual(choices, ['allow_once', 'reject_once'])
  console.log('PASS privileged approval, denial and audit')

  await tab('状态与记忆')
  await button('新增键值').click()
  await page.getByRole('dialog').getByLabel('命名空间').fill('demo')
  await label('键名').fill('current')
  await label('值 · JSON').fill('{"ready":true}')
  await button('保存').click()
  await text('v1').waitFor()
  await button('编辑').click()
  const changed = await page.request.put(config.b + '/v1/state/demo/current', {
    headers: { authorization: 'Bearer ' + config.token },
    data: { expected_version: 1, actor: 'peer', value: 'changed' },
  })
  assert.equal(changed.status(), 200)
  await label('值 · JSON').fill('{"ready":false}')
  await button('保存').click()
  await page
    .getByRole('dialog')
    .getByText(/VERSION_CONFLICT/)
    .waitFor()
  await button('取消').click()
  await text('v2').waitFor()
  await button('编辑').click()
  await label('值 · JSON').fill('{"ready":false}')
  await button('保存').click()
  await text('v3').waitFor()
  await button('记忆检索').click()
  for (const scope of ['persistent', 'session']) {
    await label('记忆范围').selectOption(scope)
    await button('写入记忆').click()
    await label('键名').fill('language')
    await label('记忆内容').fill('中文-' + scope)
    await page.getByPlaceholder('用逗号分隔').fill('test,preferences')
    await button('保存').click()
    await page.getByRole('dialog').waitFor({ state: 'detached' })
    await text('中文-' + scope).waitFor()
    for (const tag of ['absent', 'test', '']) {
      const complete = page.waitForResponse(response => {
        const u = new URL(response.url())
        return u.pathname === '/v1/memory/query' && u.searchParams.get('scope') === scope &&
          (u.searchParams.get('tag') || '') === tag && response.status() === 200
      })
      await label('筛选标签').fill(tag)
      const response = await complete
      assert.equal((await response.json()).length, tag === 'absent' ? 0 : 1)
      await text(tag === 'absent' ? '暂无匹配的记忆' : '中文-' + scope).waitFor()
    }
  }
  await button('触发器').click()
  await button('新增触发器').click()
  await button('创建').click()
  await button('删除').click()
  await button('确认删除').click()
  await text('暂无触发器').waitFor()
  console.log('PASS concurrent CAS, both memory scopes and trigger management')

  await tab('会话控制台')
  await agent('c/test')
  await button('任务参数').click()
  await page.getByLabel('步骤数').fill('3')
  await page.getByLabel('每步延迟').fill('1200')
  await send('recover')
  await page.locator('progress[value="2"]').last().waitFor()
  await control('crash')
  await page.locator('.banner').filter({ hasText: 'DEGRADED_LOCAL' }).waitFor()
  await agent('b/bob')
  await send('offline')
  await text('offline').last().waitFor()
  await page.locator('pre.output').filter({ hasText: 'offline' }).waitFor()
  await tab('状态与记忆')
  await button('新增键值').click()
  await page.getByRole('dialog').getByLabel('命名空间').fill('local:demo')
  await label('键名').fill('offline')
  await button('保存').click()
  await text('v1').waitFor()
  await control('recover')
  await tab('会话控制台')
  await agent('c/test')
  const paused = page
    .locator('article')
    .filter({ has: button('恢复执行') })
    .last()
  const taskId = await paused.getAttribute('data-task')
  await button('恢复执行').click()
  const recovered = page.locator('[data-task="' + taskId + '"]')
  await recovered.getByText('completed', { exact: true }).waitFor()
  const response = await page.request.get(config.b + '/v1/tasks/' + taskId, {
    headers: { authorization: 'Bearer ' + config.token },
  })
  const row = await response.json()
  assert.equal(row.result.resumed_from, 2)
  assert.deepEqual(row.result.executed_steps, [3])
  console.log('PASS Core crash, local IPC/state and step 3-only resumption')

  for (const width of [390, 320]) {
    await page.setViewportSize({ width, height: 844 })
    for (const name of ['任务工作台', '集群监控', '会话控制台', '审批中心', '状态与记忆']) {
      await tab(name)
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width)
    }
  }
  await button('退出登录').click()
  await page.setViewportSize({ width: 1280, height: 810 })
  await login(config.c)
  await tab('会话控制台')
  await agent('c/shell')
  await send('["echo","local approved"]')
  await page.getByRole('dialog').getByText('本机审批', { exact: false }).waitFor()
  await button('批准').click()
  await text('local approved').waitFor()
  assert.deepEqual(errors, [])
  console.log('PASS narrow screens, local approval, no uncaught exceptions or URL credentials')
} finally {
  fixture.stdin.end()
  await browser?.close()
  const [exitCode] = await closed
  assert.equal(exitCode, 0)
}
