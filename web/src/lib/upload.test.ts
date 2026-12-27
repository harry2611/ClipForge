import { beforeEach, describe, expect, it, vi } from 'vitest'
import { ApiError, type Upload } from './api'
import { contentType, uploadFile, type Options } from './upload'

const file = new File([new Uint8Array(25)], 'a.mp4', { lastModified: 1 })
const base: Upload = { id: 'u1', size_bytes: 25, part_size: 10, part_count: 3, status: 'uploading', uploaded_parts: [] }

describe('uploadFile', () => {
  let stored: Map<number, number>
  let saved: Map<string, string>
  let o: Options
  let api: { [K in keyof Options['api']]: ReturnType<typeof vi.fn> }
  let progress: number[]

  beforeEach(() => {
    stored = new Map()
    saved = new Map()
    progress = []
    api = {
      createUpload: vi.fn(async () => base),
      upload: vi.fn(async () => ({ ...base, uploaded_parts: [...stored.keys()] })),
      presignPart: vi.fn(async (_id: string, n: number) => String(n)),
      completeUpload: vi.fn(async () => ({ ...base, status: 'completed' })),
    }
    o = {
      api: api as unknown as Options['api'], owner: 'me', signal: new AbortController().signal, onProgress: (n) => progress.push(n),
      put: async (url, body) => void stored.set(Number(url), body.size),
      storage: { getItem: (k) => saved.get(k) ?? null, setItem: (k, v) => void saved.set(k, v), removeItem: (k) => void saved.delete(k) },
      sleep: async () => {},
    }
  })

  it('sends every part once, with the right sizes', async () => {
    expect(await uploadFile(file, o)).toBe('u1')
    expect([...stored].sort()).toEqual([[1, 10], [2, 10], [3, 5]])
    expect(progress.at(-1)).toBe(25)
    expect(saved.size).toBe(0)
  })

  it('resumes with only the missing parts', async () => {
    const pause = new AbortController()
    const put = o.put!
    await expect(uploadFile(file, {
      ...o, signal: pause.signal,
      put: async (url, body, on, signal) => {
        if (url !== '1') {
          pause.abort()
          signal.throwIfAborted()
        }
        await put(url, body, on, signal)
      },
    })).rejects.toThrow()
    expect([...stored.keys()]).toEqual([1])

    api.presignPart.mockClear()
    const onStart = vi.fn()
    await uploadFile(file, { ...o, onStart })
    expect(onStart).toHaveBeenCalledWith('u1', true)
    expect(api.presignPart.mock.calls.map((c) => c[1]).sort()).toEqual([2, 3])
    expect(api.createUpload).toHaveBeenCalledTimes(1)
  })

  it('retries a dropped part with a new URL', async () => {
    let failures = 2
    const put = o.put!
    o.put = async (url, ...rest) => {
      if (url === '2' && failures-- > 0) throw new Error('dropped')
      await put(url, ...rest)
    }
    await uploadFile(file, o)
    expect(stored.size).toBe(3)
    expect(api.presignPart.mock.calls.filter((c) => c[1] === 2)).toHaveLength(3)
  })

  it('does not retry a refusal', async () => {
    api.presignPart.mockRejectedValue(new ApiError(409, 'failed_precondition', 'aborted'))
    await expect(uploadFile(file, o)).rejects.toThrow('aborted')
    expect(api.presignPart.mock.calls.length).toBeLessThanOrEqual(3) // one per worker
    expect(api.completeUpload).not.toHaveBeenCalled()
  })

  it.each([['expired', async () => { throw new ApiError(404, 'not_found', '') }], ['aborted', async () => ({ ...base, status: 'aborted' })]])(
    'starts over when the earlier upload is %s', async (_name, answer) => {
      saved.set('clipforge.upload:me:a.mp4:25:1', 'old')
      api.upload.mockImplementation(answer)
      await uploadFile(file, o)
      expect(api.createUpload).toHaveBeenCalledOnce()
    })
})

it('goes by extension when the browser gives no type', () => {
  expect(contentType(new File([], 'Game.MKV'))).toBe('video/x-matroska')
  expect(contentType(new File([], 'notes.txt'))).toBeUndefined()
})
