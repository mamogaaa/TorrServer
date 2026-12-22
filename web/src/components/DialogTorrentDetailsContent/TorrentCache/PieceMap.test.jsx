import ReactDOM from 'react-dom'
import { act } from 'react-dom/test-utils'
import PieceMap from './PieceMap'

jest.mock('react-i18next', () => ({ useTranslation: () => ({ i18n: { language: 'ru' } }) }))

it('follows reader, distinguishes paused pieces from demand and jumps to highest priority across pages', () => {
  const panel = document.createElement('div')
  const cache = {
    PiecesCount: 400,
    Readers: [{ Reader: 3 }],
    Pieces: {
      3: { Location: 'B', Completed: true },
      4: { Size: 1, Length: 4, Priority: 0 },
      5: { Priority: 1 },
      350: { Priority: 5, Size: 2, Length: 4 },
    },
  }
  act(() => {
    ReactDOM.render(<PieceMap isMini cache={cache} />, panel)
  })
  const info = () => panel.querySelector('strong').textContent
  expect(info()).toBe('#4 · SSD + HDD · Чтение')
  expect(panel.querySelectorAll('.piece')[4].title).toContain('Частично · 25.0%')
  const queue = [...panel.querySelectorAll('.key')].find(el => el.textContent.includes('Очередь'))
  expect(queue.textContent).toContain('2')
  act(() => queue.click())
  expect(info()).toBe('#351 · Очередь · 50.0% · Сейчас (5/5)')
  act(() => {
    ReactDOM.unmountComponentAtNode(panel)
  })
})
