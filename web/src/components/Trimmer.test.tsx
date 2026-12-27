import { cleanup, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useState } from 'react'
import { afterEach, expect, it } from 'vitest'
import { Trimmer } from './Trimmer'

afterEach(cleanup)

function Harness({ duration }: { duration: number }) {
  const [range, setRange] = useState({ start: 10_000, end: 20_000 })
  return <Trimmer range={range} duration={duration} from={0} playhead={0} onChange={setRange} onSeek={() => {}} />
}

it('can be used from the keyboard, within the limits', async () => {
  render(<Harness duration={100_000} />)
  const start = screen.getByRole('slider', { name: 'Clip start' })
  const end = screen.getByRole('slider', { name: 'Clip end' })
  start.focus()
  await userEvent.keyboard('{ArrowRight}{Shift>}{ArrowRight}{/Shift}')
  expect(start.getAttribute('aria-valuetext')).toBe('0:11.1')
  await userEvent.keyboard('{Shift>}{ArrowRight>9/}{/Shift}')
  expect(start.getAttribute('aria-valuetext')).toBe('0:15.0') // five seconds before the end
  await userEvent.tab()
  expect(document.activeElement).toBe(end)
})

it('shows the overview only for long videos', () => {
  const { rerender } = render(<Harness duration={100_000} />)
  expect(screen.queryByRole('button', { name: /whole video/i })).toBeNull()
  rerender(<Harness duration={600_000} />)
  expect(screen.getByRole('button', { name: /whole video/i })).toBeTruthy()
})
