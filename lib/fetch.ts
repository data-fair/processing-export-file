import type { AxiosInstance } from 'axios'
import type { Writable } from 'node:stream'
import type { LogFunctions } from '@data-fair/lib-common-types/processings.js'
import { transformLine, type Field, type GeomField } from './transforms.ts'

export interface FetchAndWriteOpts {
  datasetHref: string
  fields: Field[]
  filters: any[] | undefined
  geomField: GeomField | undefined
  axios: AxiosInstance
  log: LogFunctions
  writeStreams: Writable[]
  isStopped: () => boolean
  pageSize?: number
}

async function buildLinesUrl (datasetHref: string, fields: Field[], filters: any[] | undefined, size: number): Promise<URL> {
  const { filters2qs } = await import('@data-fair/lib-utils/filters/index.js')
  const urlObj = new URL(datasetHref + '/lines')
  urlObj.searchParams.set('size', String(size))
  if (fields.length) urlObj.searchParams.set('select', fields.map(f => f.key).join(','))
  if (filters?.length) urlObj.searchParams.set('qs', filters2qs(filters))
  return urlObj
}

/**
 * Number of lines the export will actually contain, filters included.
 */
export async function countLines (datasetHref: string, filters: any[] | undefined, axios: AxiosInstance): Promise<number> {
  const url = await buildLinesUrl(datasetHref, [], filters, 0)
  const { data }: { data: any } = await axios(url.href)
  return data.total
}

/**
 * data-fair throttles /lines on the bytes it sends, and a JSON page repeats every column name on every
 * line: compact-json names the columns once and keeps the JSON types (objects included).
 * Contract: https://github.com/data-fair/data-fair/blob/master/docs/architecture/compact-json.md
 */
export const pageResults = (doc: any): Record<string, any>[] => {
  // axios keeps a body that is not valid JSON as text, a cut page must not pass for an empty one
  if (typeof doc !== 'object' || doc === null) throw new Error('A page of the dataset lines is not valid JSON, it was probably cut by a server error')
  // a data-fair without compact-json ignores the format and answers the plain JSON envelope
  if (!doc.rows) return doc.results
  const columns: string[] = doc.columns
  return doc.rows.map((values: any[]) => {
    const line: Record<string, any> = {}
    for (let i = 0; i < columns.length; i++) line[columns[i]] = values[i]
    return line
  })
}

export async function fetchAndWriteData (opts: FetchAndWriteOpts): Promise<void> {
  const { datasetHref, fields, filters, geomField, axios, log, writeStreams, isStopped, pageSize = 10000 } = opts

  const urlObj = await buildLinesUrl(datasetHref, fields, filters, pageSize)
  urlObj.searchParams.set('format', 'compact-json')
  let url: string | undefined = urlObj.href

  await log.task('Downloading the dataset lines')
  let total: number | undefined
  let count = 0

  try {
    while (url) {
      if (isStopped()) return
      const { data }: { data: any } = await axios(url)
      const results = pageResults(data)
      url = data.next
      total ??= data.total
      // the next link comes from the response, only follow it on the dataset's own origin
      if (url && new URL(url).origin !== urlObj.origin) throw new Error(`The next page link ${url} is not on the origin of the dataset (${urlObj.origin}), it is not followed`)
      for (const line of results) {
        transformLine(line, fields, geomField)
        for (const writeStream of writeStreams) {
          const keepWriting = writeStream.write(line)
          if (!keepWriting) await new Promise<void>((resolve) => writeStream.once('drain', () => resolve()))
        }
      }
      count += results.length
      await log.progress('Downloading the dataset lines', count, total ?? count)
    }
  } finally {
    for (const writeStream of writeStreams) writeStream.end()
  }
}
