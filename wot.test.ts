import { expect, test, vi } from 'vitest'

vi.mock('./lists', () => ({ loadFollowsList: vi.fn(), loadMuteList: vi.fn() }))

import { loadFollowsList, loadMuteList } from './lists'
import { loadWoT } from './wot'

test('uses the current two-hop graph without relay requests or the five-day cache', async () => {
  const members = ['alice', 'bob', 'carol']
  const graph = {
    getRoot: () => 'alice',
    getNonOvermutedUsersInDistanceOrder: vi.fn(() => members),
  }
  expect(await loadWoT('alice', graph)).toEqual(new Set(['bob', 'carol']))
  expect(graph.getNonOvermutedUsersInDistanceOrder).toHaveBeenCalledWith(2)
  members.pop()
  expect(await loadWoT('alice', graph)).toEqual(new Set(['bob']))
  expect(loadFollowsList).not.toHaveBeenCalled()
  expect(loadMuteList).not.toHaveBeenCalled()
})

test('rejects a graph for another user instead of falling back to relays', async () => {
  const graph = { getRoot: () => 'bob', getNonOvermutedUsersInDistanceOrder: vi.fn() }
  await expect(loadWoT('alice', graph)).rejects.toThrow(/root/)
  expect(graph.getNonOvermutedUsersInDistanceOrder).not.toHaveBeenCalled()
})
