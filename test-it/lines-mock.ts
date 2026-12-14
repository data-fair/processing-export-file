/** Matches the page requests of /lines, not the count request (size=0). */
export const isPage = (q: any) => q.size !== '0'

/**
 * nock reply serving a /lines page as compact-json when the request asks for it (rows named once by
 * the selected columns, null for a missing value), as the plain JSON envelope otherwise.
 */
export const linesPage = (page: { total: number, next?: string, results: Record<string, any>[] }) =>
  (uri: string | { url: string }): [number, any] => {
    const q = new URL(typeof uri === 'string' ? uri : uri.url, 'http://localhost').searchParams
    if (q.get('format') !== 'compact-json') return [200, page]
    const columns = q.get('select')!.split(',')
    const rows = page.results.map(r => columns.map(k => r[k] ?? null))
    return [200, { total: page.total, columns, rows, ...(page.next ? { next: page.next } : {}) }]
  }
