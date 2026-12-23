import ReactDOM from 'react-dom'
import { act } from 'react-dom/test-utils'

import ReadEvents from './ReadEvents'

it('separates cancelled HTTP writes, peer cancels and useful late blocks', () => {
  const panel = document.createElement('div')
  const onJump = jest.fn()
  const cache = {
    HTTPCancelled: 1,
    HTTPSentBytes: 2048,
    HTTPDiscardedBytes: 256,
    PeerCancels: { Requests: 12, Bytes: 196608, DuplicateRequests: 2, LateBlocks: 5, UsefulLateBlocks: 3 },
    Events: [{ ID: 4, At: 10, Offset: 101, Reason: 'cancelled', Piece: 11, Sent: 1024, DiscardedBytes: 256 }],
  }
  act(() => {
    ReactDOM.render(<ReadEvents cache={cache} ru onJump={onJump} />, panel)
  })
  expect(panel.querySelector('summary').textContent).toContain('Отмены HTTP 1')
  expect(panel.textContent).toContain('CANCEL 12')
  expect(panel.textContent).toContain('После отмены 5')
  expect(panel.textContent).toContain('Из них полезны 3')
  expect(panel.textContent).toContain('Не отправлено 256 B')
  act(() => panel.querySelector('button').click())
  expect(onJump).toHaveBeenCalledWith(11)
  act(() => {
    ReactDOM.render(<ReadEvents cache={{}} ru={false} onJump={onJump} />, panel)
  })
  expect(panel.textContent).toBe('Read events')
  act(() => {
    ReactDOM.unmountComponentAtNode(panel)
  })
})
