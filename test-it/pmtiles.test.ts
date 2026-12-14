import { strict as assert } from 'node:assert'
import { describe, it } from 'node:test'
import { countTilesExceedingMaxSize } from '../lib/execute.ts'

describe('countTilesExceedingMaxSize', () => {
  it('counts each tile once, even when tippecanoe retries it', () => {
    const stderr = [
      'tile 6/32/22 size is 863237 with detail 12, >500000    ',
      'Going to try keeping the sparsest 52.13% of the features to make it fit',
      'tile 6/32/22 size is 500123 with detail 12, >500000',
      'tile 7/64/45 size is 600000 with detail 12, >500000'
    ].join('\n')
    assert.equal(countTilesExceedingMaxSize(stderr), 2)
  })

  it('returns 0 when no tile exceeded the limit', () => {
    assert.equal(countTilesExceedingMaxSize('10000 features, 377942 bytes of geometry'), 0)
  })
})
