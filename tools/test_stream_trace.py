import unittest

from stream_trace import ranges, sample


def reader(index, mode='active'):
    return dict(Reader=index, Start=index, End=index + 3, Mode=mode, WaitMS=index, BufferMS=100)


class TraceTests(unittest.TestCase):
    def test_numeric_ranges(self):
        self.assertEqual(ranges([11, 0, 9, 9, 10, 4]), '0 4 9-11')

    def test_streams_and_late_responses(self):
        result = sample({
            'Readers': [reader(0), reader(10), reader(70, 'technical')],
            'Plan': {'0': {'Priority': 5}, '11': {'Priority': 3}, '70': {'Priority': 1}},
            'Pending': {'0': 10, '3': 2, '11': 7, '70': 1, '100': 0},
            'Pieces': {'90': {'Parked': True}},
            'Hash': 'private',
            'Torrent': {'title': 'private'},
        })
        self.assertEqual(result['heads'], '0 10')
        self.assertEqual(result['other_heads'], '70')
        self.assertEqual(result['max_wait_ms'], 10)
        self.assertEqual(result['parked_pieces'], 1)
        self.assertEqual(result['pending_blocks'], 20)
        self.assertEqual(result['unplanned_blocks'], 2)
        self.assertEqual(result['unplanned'], '3')
        self.assertEqual(result['outside_active_windows'], '3 70')
        self.assertNotIn('private', str(result))

    def test_no_readers(self):
        result = sample(dict(Readers=None, Plan=None, Pending=None, Pieces=None, Torrent=None))
        self.assertEqual(result['active'], 0)
        self.assertEqual(result['min_buffer_ms'], '')
        self.assertEqual(result['pending_blocks'], 0)


if __name__ == '__main__':
    unittest.main()
