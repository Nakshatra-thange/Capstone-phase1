import test from 'node:test'
import assert from 'node:assert/strict'
import { MAX_ALERT_GROUPS, formatAlertTime, mergeAlertGroups } from './alertUtils.js'

test('empty alert input returns empty group list', () => {
  assert.deepEqual(mergeAlertGroups([], []), [])
  assert.equal(formatAlertTime(null), '–')
  assert.equal(formatAlertTime(undefined), '–')
})

test('groups repeated (src, dst) alerts without duplicates and tracks first/last/max', () => {
  let groups = mergeAlertGroups([], [
    { src: '10.0.0.1', dst: '10.0.0.2', timestamp: 1800000010, tick: 2, score: 4.5, threshold: 3.0, explanation: 'first' },
    { src: '10.0.0.3', dst: '10.0.0.4', timestamp: 1800000020, tick: 3, score: 5.0, threshold: 3.0, explanation: 'other' },
    { src: '10.0.0.1', dst: '10.0.0.2', timestamp: 1800000030, tick: 4, score: 9.2, threshold: 3.0, explanation: 'peak' },
  ])

  assert.equal(groups.length, 2)
  assert.equal(groups[0].key, JSON.stringify(['10.0.0.1', '10.0.0.2']))
  assert.equal(groups[0].count, 2)
  assert.equal(groups[0].firstTimestamp, 1800000010)
  assert.equal(groups[0].lastTimestamp, 1800000030)
  assert.equal(groups[0].firstTick, 2)
  assert.equal(groups[0].lastTick, 4)
  assert.equal(groups[0].maxScore, 9.2)
  assert.equal(groups[0].latestScore, 9.2)
  assert.equal(groups[0].threshold, 3.0)

  // Subsequent batch updates existing group without lowering maxScore.
  groups = mergeAlertGroups(groups, [
    { src: '10.0.0.1', dst: '10.0.0.2', timestamp: 1800000040, tick: 5, score: 3.4, threshold: 3.0, explanation: 'later' },
  ])
  assert.equal(groups.length, 2)
  assert.equal(groups[0].count, 3)
  assert.equal(groups[0].maxScore, 9.2)
  assert.equal(groups[0].latestScore, 3.4)
  assert.equal(groups[0].lastTick, 5)
})

test('bounds tracked groups to maxGroups (default 200)', () => {
  assert.equal(MAX_ALERT_GROUPS, 200)
  const many = Array.from({ length: 250 }, (_, i) => ({
    src: `src_${i}`,
    dst: `dst_${i}`,
    timestamp: 1800000000 + i,
    tick: 4,
    score: 3.5,
    threshold: 3.0,
  }))
  const groups = mergeAlertGroups([], many)
  assert.equal(groups.length, 200)
  // Oldest 50 were evicted; newest remains at index 0.
  assert.equal(groups[0].key, JSON.stringify(['src_249', 'dst_249']))
  assert.equal(groups.some(g => g.key === JSON.stringify(['src_0', 'dst_0'])), false)
})

test('grouping key is collision-safe when endpoints contain delimiters', () => {
  const groups = mergeAlertGroups([], [
    { src: 'a|b', dst: 'c', timestamp: 1800000030, tick: 4, score: 3.1 },
    { src: 'a', dst: 'b|c', timestamp: 1800000031, tick: 4, score: 3.2 },
  ])
  assert.equal(groups.length, 2)
  assert.notEqual(groups[0].key, groups[1].key)
})

test('grouping is invariant to ground-truth labels', () => {
  const a1 = [{ src: 'a', dst: 'b', timestamp: 1800000030, tick: 4, score: 3.0, threshold: 3.0, label: 1 }]
  const a0 = [{ src: 'a', dst: 'b', timestamp: 1800000030, tick: 4, score: 3.0, threshold: 3.0, label: 0 }]
  assert.deepEqual(mergeAlertGroups([], a1), mergeAlertGroups([], a0))
})
