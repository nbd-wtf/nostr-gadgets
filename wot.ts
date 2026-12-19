/**
 * @module
 * Contains helpers for dealing with the default "web-of-trust", i.e. follows of follows.
 */

import { createStore, get, set, UseStore } from 'idb-keyval'
import { loadFollowsList, loadMuteList } from './lists'

var store: UseStore

/** The read-only subset of nostr-social-graph used for a two-hop lookup. */
export type WoTGraph = {
  getRoot(): string
  getNonOvermutedUsersInDistanceOrder(maxDistance: number): Iterable<string>
}

/**
 * Load a user's web of trust. If the app already maintains a SocialGraph,
 * read its current two-hop neighborhood with its mute and propagation policy.
 * This path neither queries relays nor reads or updates the list cache.
 * Otherwise, use the existing cached follow-list lookup.
 */
export async function loadWoT(pubkey: string, graph?: WoTGraph): Promise<Set<string>> {
  if (graph) {
    if (graph.getRoot() !== pubkey) throw new Error('WoT graph root does not match pubkey')
    const members = new Set(graph.getNonOvermutedUsersInDistanceOrder(2))
    members.delete(pubkey)
    return members
  }

  if (!store) store = createStore(`@nostr/gadgets/wot`, 'cache')

  const now = Date.now() / 1000
  let res = await get<{ pubkeys: string[]; lastAttempt: number }>(`${pubkey}`, store)
  if (
    !res ||
    res.lastAttempt < now - 60 * 60 * 24 * 5 /* 5 days old */ ||
    (res.lastAttempt < now * 60 * 60 * 12 && res.pubkeys.length < 5) /* basically empty */
  ) {
    const fl = await loadFollowsList(pubkey).then(fl => fl.items)
    const mutes = await loadMuteList(pubkey).then(fl => fl.items.filter(m => m.label === 'pubkey').map(m => m.value))
    return Promise.all(fl.map(f => loadFollowsList(f).then(fl => fl.items))).then(ffln => {
      const wot = new Set<string>()

      for (let i = 0; i < ffln.length; i++) {
        for (let j = 0; j < ffln[i].length; j++) {
          const pk = ffln[i][j]
          if (!wot.has(pk) && mutes.indexOf(pk) === -1) {
            wot.add(pk)
          }
        }
      }

      set(`${pubkey}`, { pubkeys: Array.from(wot), lastAttempt: now }, store)
      return wot
    })
  } else {
    return new Set(res.pubkeys)
  }
}
