import { expect, test } from '@playwright/test'
import { execFileSync } from 'node:child_process'
import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const shots = process.env.SHOTS // a folder to save screenshots in
let video: string

test.beforeAll(() => {
  video = join(mkdtempSync(join(tmpdir(), 'clipforge-')), 'match.mp4')
  execFileSync('ffmpeg', ['-v', 'error', '-f', 'lavfi', '-i', 'testsrc2=size=1280x720:rate=30', '-f', 'lavfi', '-i', 'sine', '-t', '30',
    '-c:v', 'libx264', '-preset', 'ultrafast', '-b:v', '4M', '-g', '30', '-c:a', 'aac', video])
})

test('sign up, upload with a pause, cut, watch, delete', async ({ page, browser }) => {
  const problems: string[] = []
  page.on('pageerror', (e) => problems.push(e.message))
  const shot = async (name: string) => shots && void (await page.screenshot({ path: join(shots, `${name}.png`) }))
  const title = `Match point ${Date.now()}`

  // Sent to sign in first, then back.
  await page.goto('/upload')
  await page.getByRole('link', { name: 'Create an account' }).click()
  await page.getByLabel('Display name').fill('Ana')
  await page.getByLabel('Email').fill(`e2e-${Date.now()}@example.com`)
  await page.getByLabel('Password').fill('a long password')
  await shot('signup')
  await page.getByRole('main').getByRole('button', { name: 'Sign up' }).click()
  await expect(page.getByRole('heading', { name: 'Upload a video' })).toBeVisible()
  await shot('upload')

  // Slow storage down enough to pause in the middle.
  await page.route('**/media/sources/**', async (r) => {
    await new Promise((f) => setTimeout(f, 1500))
    await r.continue().catch(() => {})
  })
  await page.locator('input[type=file]').setInputFiles(video)
  await page.getByRole('button', { name: 'Pause' }).click()
  await expect(page.getByRole('heading', { name: 'Upload paused' })).toBeVisible()
  await page.unroute('**/media/sources/**')

  // A reload loses the page's state, but not the upload.
  await page.reload()
  await page.locator('input[type=file]').setInputFiles(video)
  await expect(page.getByText('Continuing an earlier upload.').or(page.getByRole('heading', { name: 'Cut your clip' }))).toBeVisible()

  await expect(page.getByRole('heading', { name: 'Cut your clip' })).toBeVisible({ timeout: 20_000 })
  const start = page.getByRole('slider', { name: 'Clip start' })
  await expect(start).toHaveAttribute('aria-valuetext', '0:00.0')
  const selection = (await page.getByTestId('selection').boundingBox())!
  await page.mouse.move(selection.x + selection.width / 2, selection.y + selection.height / 2)
  await page.mouse.down()
  await page.mouse.move(selection.x + selection.width / 2 + 100, selection.y + 20, { steps: 5 })
  await page.mouse.up()
  await expect(start).not.toHaveAttribute('aria-valuetext', '0:00.0')
  await page.getByLabel('Start', { exact: true }).fill('0:05')
  await page.getByLabel('Start', { exact: true }).press('Enter')
  await expect(start).toHaveAttribute('aria-valuetext', '0:05.0')
  await page.getByLabel('End', { exact: true }).fill('12.5')
  await page.getByLabel('End', { exact: true }).press('Enter')
  await expect(page.getByText('7.5 seconds')).toBeVisible()
  await page.getByLabel('Title').fill(title)
  await page.waitForTimeout(1500) // for the filmstrip
  await shot('edit')
  await page.getByRole('button', { name: 'Create clip' }).click()

  // The status changes without a reload.
  const row = page.getByRole('listitem').filter({ hasText: title })
  await expect(row.getByText(/Waiting to render|Rendering/)).toBeVisible()
  await shot('clips-rendering')
  await expect(row.getByText('Ready')).toBeVisible({ timeout: 30_000 })
  await shot('clips')

  // A stranger finds it in the feed and watches it.
  const context = await browser.newContext()
  const guest = await context.newPage()
  guest.on('pageerror', (e) => problems.push(e.message))
  await expect(async () => {
    await guest.goto('/new')
    await expect(guest.getByRole('link', { name: new RegExp(title) })).toBeVisible({ timeout: 2000 })
  }).toPass({ timeout: 15_000 })
  await guest.waitForLoadState('networkidle')
  if (shots) await guest.screenshot({ path: join(shots, 'feed.png') })
  await guest.getByRole('link', { name: new RegExp(title) }).click()
  const player = guest.getByLabel(title)
  await expect(guest.getByLabel('Quality')).toBeVisible()
  const counted = guest.waitForResponse((r) => r.url().endsWith('/views') && r.status() === 204)
  await player.evaluate((v: HTMLVideoElement) => ((v.muted = true), v.play()))
  await counted
  expect(await player.evaluate((v: HTMLVideoElement) => v.currentTime)).toBeGreaterThan(2.5)
  if (shots) await guest.screenshot({ path: join(shots, 'watch.png') })
  await context.close()

  // Reloading during a refresh can lose the answer after the server has acted.
  // Doing that on purpose must not sign anyone out.
  let lost = 0
  await page.route('**/v1/auth/refresh', async (r) => {
    // Sent from here rather than the browser, so the new cookie is lost too.
    const { cookie = '' } = await r.request().allHeaders()
    lost = (await fetch(r.request().url(), { method: 'POST', headers: { cookie } })).status
    await r.abort()
  }, { times: 1 })
  await page.reload()
  await expect.poll(() => lost).toBe(200)
  await page.reload()
  await expect(page.getByRole('button', { name: 'Sign out' })).toBeVisible()

  // Renaming and deleting work.
  await row.getByRole('button', { name: 'Rename' }).click()
  await page.getByLabel('Title').fill(`${title} (final)`)
  await page.getByRole('button', { name: 'Save' }).click()
  await expect(row.getByRole('link', { name: `${title} (final)` })).toBeVisible()
  await page.setViewportSize({ width: 360, height: 800 })
  await shot('clips-phone')
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true)
  expect((await page.getByRole('banner').boundingBox())!.height).toBeLessThan(70) // the header stays on one row
  await row.getByRole('button', { name: 'Delete' }).click()
  await page.getByRole('button', { name: 'Delete clip' }).click()
  await expect(page.getByRole('heading', { name: 'Nothing here yet' })).toBeVisible()

  await page.getByRole('button', { name: 'Sign out' }).click()
  await expect(page.getByRole('heading', { name: 'Sign in' })).toBeVisible()
  expect(problems).toEqual([])
})
