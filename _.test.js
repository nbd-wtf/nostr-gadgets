import { expect, test, describe, beforeAll, afterAll, vi } from 'vitest'
import { generateSecretKey, getPublicKey, finalizeEvent } from '@nostr/tools/pure'
import { normalizeURL } from '@nostr/tools/utils'

import { loadNostrUser } from './metadata'
import { loadRelayList, loadFollowsList, makeListFetcher, itemsFromTags, isFresh } from './lists'
import { loadWoT } from './wot'
import { loadRelaySets } from './sets'
import { outboxFilterRelayBatch } from './outbox'
import { pool, purgatory, replaceableStore, setReplaceableStore } from './global'
import { isHex32, globalism } from './utils'
import { RedEventStore } from './redstore'
import { defaultReplaceableStore } from './replaceable-store'
import { Purgatory } from './purgatory'
import { loadRelayInfo } from './relays'

const TEST_PUBKEYS = {
  fiatjaf: '3bf0c63fcb93463407af97a5e5ee64fa883d107ef9e558472c4eb9aaaefa459d',
  jb55: '32e1827635450ebb3c5a7d12c1f8e7b2b514439ac10a67eef3d9fd9c5c68e245',
  hodlbod: '97c70a44366a6535c145b333f973ea86dfdc2d7a99da618c40c64705ad98e322',
  pablo: 'fa984bd7dbb282f07e16e7ae87b26a2a7b9b90b7246a44771f0cf5ae58018f52',
  daniele: '7bdef7be22dd8e59f4600e044aa53a1cf975a9dc7d27df5833bc77db784a5805',
}

describe('replaceables_localstorage', () => {
  beforeAll(() => {
    setReplaceableStore(defaultReplaceableStore)
    window.localStorage.removeItem('@nostr/gadgets/replaceables')
  })

  testReplaceables()
})
describe('replaceables_redstore', () => {
  beforeAll(async () => {
    const TEST_DB_NAME = '_.test.replaceables.db'

    const dbs = await RedEventStore.list()
    for (let db of dbs) {
      if (db.name === TEST_DB_NAME) await RedEventStore.delete(db.name)
    }

    setReplaceableStore(new RedEventStore(null, TEST_DB_NAME, null))
  })

  testReplaceables()
})

function testReplaceables() {
  test('loadNostrUser', async () => {
    const users = await Promise.all([
      loadNostrUser(TEST_PUBKEYS.fiatjaf),
      loadNostrUser(TEST_PUBKEYS.hodlbod),
      loadNostrUser(TEST_PUBKEYS.pablo),
      loadNostrUser(TEST_PUBKEYS.daniele),
      loadNostrUser(TEST_PUBKEYS.jb55),
    ])
    expect(users.length).toEqual(5)
    expect(users[0].pubkey).toEqual(TEST_PUBKEYS.fiatjaf)
    expect(users[0].shortName).toEqual('fiatjaf')
    expect(users[1].pubkey).toEqual(TEST_PUBKEYS.hodlbod)
    expect(users[2].pubkey).toEqual(TEST_PUBKEYS.pablo)
    expect(users[3].shortName).toEqual('dtonon')
    expect(users[4]).toBeTruthy()
  })

  test('loadRelayList', async () => {
    const results = await Promise.all([
      loadRelayList(TEST_PUBKEYS.fiatjaf),
      loadRelayList(TEST_PUBKEYS.hodlbod),
      loadRelayList(TEST_PUBKEYS.pablo),
    ])

    expect(results.length).toEqual(3)
    results.forEach(result => {
      expect(result.items).toBeTruthy()
      expect(Array.isArray(result.items)).toEqual(true)
    })
  })

  test('loadFollowsList_refreshStyle', async () => {
    const secret = generateSecretKey()
    const pubkey = getPublicKey(secret)

    // 1. call with false, should return empty
    let result = await loadFollowsList(pubkey, [], false)
    expect(result.items).toEqual([])
    expect(result.event).toBe(null)
    expect(result[isFresh]).toBeFalsy()

    // 2. call with an event to force it to be cached for that pubkey
    const arbitraryEvent = finalizeEvent(
      {
        created_at: Math.floor(Date.now() / 1000),
        kind: 13333,
        tags: [['p', TEST_PUBKEYS.jb55]],
        content: '',
      },
      secret,
    )
    result = await loadFollowsList(pubkey, [], arbitraryEvent)
    expect(result.items).toEqual([TEST_PUBKEYS.jb55])
    expect(result.event.id).toEqual(arbitraryEvent.id)
    expect(result[isFresh]).toBeTruthy()

    // 3. call with false again, should return the same
    result = await loadFollowsList(pubkey, [], false)
    expect(result.items).toEqual([TEST_PUBKEYS.jb55])
    expect(result.event.id).toEqual(arbitraryEvent.id)
    expect(result[isFresh]).toBeFalsy()

    // 3. call with false again, should return the same
    result = await loadFollowsList(pubkey, [], false)
    expect(result.items).toEqual([TEST_PUBKEYS.jb55])
    expect(result.event.id).toEqual(arbitraryEvent.id)
    expect(result[isFresh]).toBeFalsy()

    // 4. make a new Fetcher so the memory cache is not reused
    const newFetcher = makeListFetcher(
      13333,
      [],
      itemsFromTags(tag => {
        if (tag.length >= 2 && tag[0] === 'p' && isHex32(tag[1])) {
          return tag[1]
        }
      }),
    )

    // call with false, should still return that arbitrary event
    result = await newFetcher(pubkey, [], false)
    expect(result.items).toEqual([TEST_PUBKEYS.jb55])
    expect(result.event.id).toEqual(arbitraryEvent.id)
    expect(result[isFresh]).toBeFalsy()
  })

  test('loadRelaySets', async () => {
    const result = await loadRelaySets(TEST_PUBKEYS.fiatjaf)

    expect(result['f4qt86BG85u8POyWO6OMWznNg7innDxp'].items.includes('wss://pyramid.fiatjaf.com/')).toBeTruthy()
    expect(result.lastAttempt).toBeFalsy()
  })
}

describe('metadata_malformed', () => {
  const previousStore = replaceableStore
  const now = Math.round(Date.now() / 1000)
  const newPubkey = () => getPublicKey(generateSecretKey())
  const profile = content => {
    const pubkey = newPubkey()
    events[pubkey] = { id: '', sig: '', tags: [], kind: 0, created_at: now, pubkey, content }
    return pubkey
  }

  const events = {}
  let failStore = false
  let subscribe

  beforeAll(() => {
    setReplaceableStore({
      async loadReplaceables(specs) {
        if (failStore) throw new Error('store failure')
        return specs.map(([kind, pubkey]) => (kind === 0 && events[pubkey] ? [now, events[pubkey]] : [now, undefined]))
      },
      saveEvent: async () => true,
      deleteReplaceable: async () => {},
    })

    // relays that never have anything
    subscribe = vi.spyOn(pool, 'subscribeMap').mockImplementation((_, params) => {
      setTimeout(() => params.onclose?.([]))
      return { close() {} }
    })
  })

  afterAll(() => {
    vi.restoreAllMocks()
    setReplaceableStore(previousStore)
  })

  const metadataFetches = () => subscribe.mock.calls.filter(([, params]) => params.label.includes('metadata(')).length

  test('bad events do not affect the others', async () => {
    const good = profile('{"name":"good"}')
    const bad = ['null', '[]', '"x"', '{"nip05":42}', '{"name":{}}', '{'].map(profile)
    const [goodUser, ...badUsers] = await Promise.all([good, ...bad].map(pk => loadNostrUser(pk)))
    expect(goodUser.shortName).toEqual('good')
    for (const user of badUsers) expect(user.shortName).toMatch(/^npub1/)
    expect(badUsers[0].metadata).toEqual({})
  })

  test('invalid pubkey only rejects its own request', async () => {
    const good = profile('{"name":"good"}')
    const [invalid, valid] = await Promise.allSettled([loadNostrUser('nothex'), loadNostrUser(good)])
    expect(invalid.status).toEqual('rejected')
    expect(valid.value.shortName).toEqual('good')
  })

  test('store failure rejects and is not cached', async () => {
    const good = profile('{"name":"good"}')
    failStore = true
    try {
      await expect(loadNostrUser(good)).rejects.toThrow('store failure')
    } finally {
      failStore = false
    }
    expect((await loadNostrUser(good)).shortName).toEqual('good')
  })

  test('blank results are retried only after a while', async () => {
    const pubkey = newPubkey()
    const before = metadataFetches()
    await loadNostrUser(pubkey)
    await loadNostrUser(pubkey)
    expect(metadataFetches()).toEqual(before + 1)

    const later = Date.now() + 61 * 1000
    const clock = vi.spyOn(Date, 'now').mockReturnValue(later)
    try {
      await loadNostrUser(pubkey)
    } finally {
      clock.mockRestore()
    }
    expect(metadataFetches()).toEqual(before + 2)
  })

  test('subscription failure does not hang', async () => {
    const pubkey = newPubkey()
    await loadRelayList(pubkey)
    subscribe.mockImplementationOnce(() => {
      throw new Error('subscription failure')
    })
    expect((await loadNostrUser(pubkey)).metadata).toEqual({})
  })
})

test('wot', async () => {
  const wot = await loadWoT('96ae9c5b38add45212555f9ed039f2c3f2fba66e9ecd3d76d28746b0ad3df5a5')
  expect(wot.size).toBeGreaterThan(1000)
  expect(wot.has(TEST_PUBKEYS.hodlbod)).toBe(true)
  expect(wot.has(TEST_PUBKEYS.pablo)).toBe(true)
  expect(wot.has(TEST_PUBKEYS.daniele)).toBe(true)
})

test('globalism', async () => {
  const relays = await globalism([TEST_PUBKEYS.fiatjaf, TEST_PUBKEYS.hodlbod, TEST_PUBKEYS.pablo, TEST_PUBKEYS.daniele])
  expect(relays.length).toBeGreaterThan(8)
  expect(relays.includes('wss://pyramid.fiatjaf.com/')).toBe(true)
  expect(relays.includes('wss://relay.damus.io/')).toBe(true)
})

test('outbox_filter_batch', async () => {
  const result = await outboxFilterRelayBatch(
    [TEST_PUBKEYS.fiatjaf, TEST_PUBKEYS.hodlbod, TEST_PUBKEYS.pablo, TEST_PUBKEYS.daniele],
    [{ kinds: [1], limit: 10 }],
  )

  expect(result.length).toBeGreaterThan(2)
  expect(result.length).toBeLessThan(12)

  const counts = {}

  result.forEach(decl => {
    expect(decl.filter.kinds).toEqual([1])
    expect(decl.filter.limit).toEqual(10)
    expect(Array.isArray(decl.filter.authors)).toBe(true)
    expect(decl.filter.authors.length).toBeGreaterThan(0)

    decl.filter.authors.forEach(pubkey => {
      counts[pubkey] = (counts[pubkey] || 0) + 1
    })
  })

  expect(counts[TEST_PUBKEYS.pablo]).toBeGreaterThan(2)
  expect(counts[TEST_PUBKEYS.hodlbod]).toBeGreaterThan(2)
  expect(counts[TEST_PUBKEYS.daniele]).toBeGreaterThan(2)
  expect(counts[TEST_PUBKEYS.fiatjaf]).toBeGreaterThanOrEqual(2)
})

describe('purgatory', async () => {
  test('basic', async () => {
    window.localStorage.removeItem('@nostr/gadgets/purgatory')
    const invalidRelayUrl = 'wss://relay.example.com'

    const event = await pool.get([invalidRelayUrl], { kinds: [1] })
    expect(event).toBeNull()

    // check that relay was added to purgatory
    expect(purgatory.state[normalizeURL(invalidRelayUrl)]).toBeTruthy()
    expect(purgatory.state[normalizeURL(invalidRelayUrl)].failures).toEqual(1)

    // check that purgatory now blocks connections to this relay
    expect(purgatory.allowConnectingToRelay(normalizeURL(invalidRelayUrl), ['read', [{ kinds: [1] }]])).toBe(false)
  })

  test('cross-session', async () => {
    const label = '@nostr/gadgets/purgatory/test'
    window.localStorage.removeItem(label)
    const relayUrl = normalizeURL('wss://relay.example2.com')
    const p = new Purgatory(label)

    // 2 failures = 4 min penalty. After 4 min, decays to 1 failure.
    p.state[relayUrl] = { failures: 2, lastAttempt: Math.round(Date.now() / 1000) - 60 * 3 }
    expect(p.allowConnectingToRelay(relayUrl, ['read', [{ kinds: [1] }]])).toBe(false)

    // after 4 min, penalty expired → decay to 1 failure
    p.state[relayUrl].lastAttempt = Math.round(Date.now() / 1000) - 60 * 5
    expect(p.allowConnectingToRelay(relayUrl, ['read', [{ kinds: [1] }]])).toBe(true)
    expect(p.state[relayUrl].failures).toEqual(1)

    // 1 failure = 2 min penalty, after penalty → cleared entirely
    p.state[relayUrl].lastAttempt = Math.round(Date.now() / 1000) - 60 * 3
    expect(p.allowConnectingToRelay(relayUrl, ['read', [{ kinds: [1] }]])).toBe(true)
    expect(p.state[relayUrl]).toBeUndefined()

    // max cap: 6 failures capped at 10 min, still blocked at 8 min
    p.state[relayUrl] = { failures: 6, lastAttempt: Math.round(Date.now() / 1000) - 60 * 8 }
    expect(p.allowConnectingToRelay(relayUrl, ['read', [{ kinds: [1] }]])).toBe(false)

    // after 10 min, allowed + decays to 5 failures
    p.state[relayUrl].lastAttempt = Math.round(Date.now() / 1000) - 60 * 11
    expect(p.allowConnectingToRelay(relayUrl, ['read', [{ kinds: [1] }]])).toBe(true)
    expect(p.state[relayUrl].failures).toEqual(5)
  })
})

test('relay-info-favicons', async () => {
  const withFavicon = await loadRelayInfo('wss://relays.land/spatianostra')
  expect(withFavicon?.icon).toBeTruthy()
  expect(withFavicon?.icon.endsWith('/favicon.ico')).toBe(true)

  const noFavicon = await loadRelayInfo('wss://fiatjaf.com')
  expect(noFavicon?.icon).toBeFalsy()

  const customIcon = await loadRelayInfo('wss://nostr21.com')
  expect(customIcon?.icon).toBeTruthy()
  expect(customIcon?.icon.endsWith('/favicon.ico')).toBe(false)
})

test('relay-info', async () => {
  // test with a valid relay
  const relayInfo = await loadRelayInfo('relay.damus.io')
  expect(relayInfo).toBeTruthy()
  expect(relayInfo.name).toBe('damus.io')
  expect(relayInfo.description.includes('Damus')).toBeTruthy()

  // test with cache (second call returns cached)
  const cachedInfo = await loadRelayInfo('wss://relay.damus.io')
  expect(cachedInfo).toEqual(relayInfo)

  // test with an invalid relay
  const invalid = await loadRelayInfo('wss://invalid.example.com')
  expect(invalid).toBe(null)

  // test parallel fetches
  const [first, another, yetAnother] = await Promise.all([
    loadRelayInfo('wss://relay.damus.io'),
    loadRelayInfo('relay.primal.net'),
    loadRelayInfo('indexer.coracle.social'),
  ])
  expect(first).toEqual(relayInfo)
  expect(another.software.includes('strfry')).toBeTruthy()
  expect(yetAnother.software.includes('git')).toBeTruthy()
})
