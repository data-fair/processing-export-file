import { strict as assert } from 'node:assert'
import { describe, it } from 'node:test'
import { Writable } from 'node:stream'
import { fetchAndWriteData, pageResults } from '../lib/fetch.ts'

const log: any = { task: async () => {}, progress: async () => {} }

const collector = () => {
  const lines: any[] = []
  const writeStream = new Writable({ objectMode: true, write (chunk, _enc, cb) { lines.push(chunk); cb() } })
  return { lines, writeStream }
}

const datasetHref = 'https://df.example.com/data-fair/api/v1/datasets/ds1'
const typedFields = [
  { key: 's', type: 'string' },
  { key: 'n', type: 'number' },
  { key: 'i', type: 'integer' },
  { key: 'b', type: 'boolean' }
]

describe('fetchAndWriteData', () => {
  it('does not follow a next link to another origin', async () => {
    const urls: string[] = []
    const axios: any = async (url: string) => {
      urls.push(url)
      return { data: { total: 2, results: [{ a: 1 }], next: 'https://evil.example.com/lines?page=2' } }
    }
    const writeStream = new Writable({ objectMode: true, write (_chunk, _enc, cb) { cb() } })
    await assert.rejects(fetchAndWriteData({
      datasetHref: 'https://df.example.com/data-fair/api/v1/datasets/ds1',
      fields: [],
      filters: undefined,
      geomField: undefined,
      axios,
      log,
      writeStreams: [writeStream],
      isStopped: () => false
    }), /next page link .* is not on the origin of the dataset/)
    assert.equal(urls.length, 1)
  })

  it('downloads compact-json pages and follows the next link', async () => {
    const urls: string[] = []
    const axios: any = async (url: string) => {
      urls.push(url)
      if (urls.length === 1) {
        return {
          data: {
            total: 3,
            columns: ['s', 'n', 'i', 'b'],
            rows: [['a "quoted", text', 1.5, 42, true], ['', null, null, false]],
            next: `${datasetHref}/lines?size=10000&format=compact-json&after=2`
          }
        }
      }
      return { data: { columns: ['s', 'n', 'i', 'b'], rows: [['last', -3, null, null]] } }
    }
    const { lines, writeStream } = collector()
    await fetchAndWriteData({ datasetHref, fields: typedFields, filters: undefined, geomField: undefined, axios, log, writeStreams: [writeStream], isStopped: () => false })
    assert.deepEqual(lines, [
      { s: 'a "quoted", text', n: 1.5, i: 42, b: true },
      { s: '', n: undefined, i: undefined, b: false },
      { s: 'last', n: -3, i: undefined, b: undefined }
    ])
    const first = new URL(urls[0])
    assert.equal(first.searchParams.get('format'), 'compact-json')
    assert.equal(first.searchParams.get('select'), 's,n,i,b')
    assert.equal(urls.length, 2)
    assert.ok(urls[1].includes('after=2'))
  })

  it('keeps the object values of a compact-json page', () => {
    assert.deepEqual(pageResults({ columns: ['g'], rows: [[{ type: 'Point', coordinates: [1, 2] }]] }), [{ g: { type: 'Point', coordinates: [1, 2] } }])
  })

  it('reads the plain JSON envelope of a data-fair without compact-json', () => {
    assert.deepEqual(pageResults({ total: 1, results: [{ a: 1 }] }), [{ a: 1 }])
  })

  it('fails on a page that is not valid JSON', () => {
    assert.throws(() => pageResults('{"total":3,"columns":\n["a"],"rows":[\n[1],\n'), /not valid JSON/)
  })
})
