import fs from 'node:fs'
import fsp from 'node:fs/promises'
import path from 'node:path'
import { pipeline, finished } from 'node:stream/promises'
import type { Writable } from 'node:stream'
import { ZipArchive } from 'archiver'
import type { LogFunctions, RunFunction } from '@data-fair/lib-common-types/processings.js'
import type { ProcessingConfig } from '#types/processingConfig/index.ts'
import type { Field, GeomField } from './transforms.ts'
import { countLines, fetchAndWriteData } from './fetch.ts'
import { uploadAttachment } from './upload.ts'
import { getCsvPipeline, getParquetPipeline, getXlsxPipeline, xlsxMaxRows } from './pipelines.ts'
import { buildVrt } from './vrt.ts'
import { runCommand, getOgrEnv } from './spawn-process.ts'

let shouldBeStopped = false

export const safeFilename = (filename: string | undefined): string => {
  const base = path.basename(filename ?? '')
  return (base && base !== '.' && base !== '..') ? base : 'export'
}

/** tippecanoe logs one `tile z/x/y size is N with detail D, >LIMIT` line per retry */
export const countTilesExceedingMaxSize = (stderr: string): number => {
  const tiles = new Set<string>()
  for (const match of stderr.matchAll(/tile (\d+\/\d+\/\d+) size is \d+ with detail \d+, >\d+/g)) {
    tiles.add(match[1])
  }
  return tiles.size
}

export const run: RunFunction<ProcessingConfig> = async (context) => {
  shouldBeStopped = false
  const { processingConfig, tmpDir, axios, log } = context
  const datasetHref = processingConfig.dataset?.href
  if (!datasetHref) throw new Error('No dataset is selected in the processing configuration')
  const filters = processingConfig.filters as any[] | undefined

  await log.step('Fetching data')

  const dataset = (await axios(datasetHref)).data
  await log.info(`Exporting the dataset ${dataset.title} (${dataset.id})`)
  const geomField: GeomField | undefined = dataset.schema.find((f: any) => f['x-concept']?.id === 'geometry')
  const latField: Field | undefined = dataset.schema.find((f: any) => f['x-concept']?.id === 'latitude')
  const lonField: Field | undefined = dataset.schema.find((f: any) => f['x-concept']?.id === 'longitude')
  const latLonField: Field | undefined = dataset.schema.find((f: any) => f['x-concept']?.id === 'latLon')

  const fields: Field[] = Array.isArray(processingConfig.fields) && processingConfig.fields.length
    ? [...processingConfig.fields as Field[]]
    : dataset.schema.filter((f: any) => !f['x-calculated'])

  let formats: string[] = processingConfig.format ?? ['csv']

  if (formats.includes('xlsx')) {
    const total = await countLines(datasetHref, filters, axios)
    if (total > xlsxMaxRows) {
      await log.warning(`Excel cannot open a worksheet with more than ${xlsxMaxRows.toLocaleString('en-US')} rows and this export has ${total.toLocaleString('en-US')} rows, the xlsx file is not generated`)
      formats = formats.filter(f => f !== 'xlsx')
      if (!formats.length) return
    }
  }

  const needsGeo = formats.some(f => ['pmtiles', 'shp', 'gpkg', 'geojson'].includes(f))
  if (needsGeo) {
    // checked before downloading anything: the run would end without uploading a file
    if (!dataset.bbox) {
      await log.error('The dataset is not geographic and cannot be converted to a geographic format')
      return
    }
    if (!geomField && !latLonField && (!latField || !lonField)) {
      await log.error('Geographic formats need a column with the geometry concept, the latLon concept, or both latitude and longitude concepts, and the dataset has none')
      return
    }
    if (latField && lonField) {
      if (!fields.find(f => f.key === latField.key)) fields.push(latField)
      if (!fields.find(f => f.key === lonField.key)) fields.push(lonField)
    } else if (geomField && !fields.find(f => f.key === geomField.key)) {
      fields.push(geomField as Field)
    } else if (latLonField && !fields.find(f => f.key === latLonField.key)) {
      fields.push(latLonField)
    }
  }

  const streamPipelines: Writable[][] = []
  const filePaths: { path: string, format: string }[] = []
  // the file name is chosen by the user, it must not move the files out of tmpDir
  const filename: string = safeFilename(processingConfig.filename)
  const label: string = processingConfig.label ?? 'Export'

  if (formats.includes('csv') || needsGeo) {
    const p = path.join(tmpDir, filename + '.csv')
    streamPipelines.push(getCsvPipeline(p, fields))
    if (formats.includes('csv')) filePaths.push({ path: p, format: 'csv' })
  }
  if (formats.includes('parquet')) {
    const p = path.join(tmpDir, filename + '.parquet')
    streamPipelines.push(getParquetPipeline(p, fields))
    filePaths.push({ path: p, format: 'parquet' })
  }
  if (formats.includes('xlsx')) {
    const p = path.join(tmpDir, filename + '.xlsx')
    streamPipelines.push(getXlsxPipeline(p, fields, label))
    filePaths.push({ path: p, format: 'xlsx' })
  }

  const pipelinePromises = streamPipelines.map(streams =>
    streams.length > 1 ? pipeline(streams) : finished(streams[0])
  )
  pipelinePromises.push(fetchAndWriteData({
    datasetHref,
    fields,
    filters,
    geomField,
    axios,
    log,
    writeStreams: streamPipelines.map(streams => streams[0]),
    isStopped: () => shouldBeStopped
  }))
  await Promise.all(pipelinePromises)

  // the files written so far are truncated, they must never be uploaded
  if (shouldBeStopped) return await logStopped(log)

  if (needsGeo) {
    await log.step('Generating the geographic files')
    const csvPath = path.join(tmpDir, filename + '.csv')
    const geojsonPath = path.join(tmpDir, filename + '.geojson')
    if (formats.includes('geojson')) filePaths.push({ path: geojsonPath, format: 'geojson' })

    const vrtPath = path.join(tmpDir, filename + '.vrt')
    await log.info('Generating the GeoJSON file')
    await fsp.writeFile(vrtPath, buildVrt({ filename, csvPath, fields, geomField, latField, lonField, latLonField }))
    await runCommand('ogr2ogr', ['-if', 'OGR_VRT', '-f', 'GEOJSON', geojsonPath, vrtPath], { env: getOgrEnv() })

    if (formats.includes('pmtiles')) {
      await log.info('Generating the PMTiles file')
      const p = path.join(tmpDir, filename + '.pmtiles')
      const mbtilesPath = path.join(tmpDir, filename + '.mbtiles')
      // GDAL defaults to MAXZOOM=5, too coarse for a map
      const wantedMaxZoom = Number(processingConfig.pmtilesMaxZoom)
      const maxZoom = Number.isInteger(wantedMaxZoom) ? Math.min(16, Math.max(0, wantedMaxZoom)) : 14
      // tippecanoe thins dense low zooms evenly, unlike GDAL which recodes whole tiles
      const wantedMaxTileSize = Number(processingConfig.pmtilesMaxTileSize)
      const maxTileSize = Number.isInteger(wantedMaxTileSize) ? Math.min(10240, Math.max(100, wantedMaxTileSize)) : 500
      const wantedSimplification = Number(processingConfig.pmtilesSimplification)
      const simplification = Number.isInteger(wantedSimplification) ? Math.min(10, Math.max(0, wantedSimplification)) : 1
      const { stderr } = await runCommand('tippecanoe', [
        '-o', mbtilesPath,
        '-l', 'default',
        '-z', String(maxZoom),
        '-Z', '0',
        `--maximum-tile-bytes=${maxTileSize * 1000}`,
        `--simplification=${simplification}`,
        '--simplify-only-low-zooms',
        '--drop-densest-as-needed',
        '--no-progress-indicator',
        '--force',
        geojsonPath
      ], { env: getOgrEnv() })
      const exceededTiles = countTilesExceedingMaxSize(stderr)
      if (exceededTiles) {
        await log.warning(`${exceededTiles} tuile(s) PMTiles ont dépassé la taille maximale configurée (${maxTileSize} Ko) : des entités ont été supprimées dans les zones les plus denses. Pour alléger les tuiles, augmentez la « Simplification des PMTiles », exportez moins de « Colonnes du jeu de données », ou augmentez la « Taille maximale d'une tuile PMTiles » pour accepter des tuiles plus lourdes.`)
      }
      await runCommand('ogr2ogr', ['-f', 'PMTiles', p, mbtilesPath], { env: getOgrEnv() })
      await fsp.rm(mbtilesPath, { force: true })
      filePaths.push({ path: p, format: 'pmtiles' })
    }
    if (formats.includes('shp')) {
      await log.info('Generating the zipped shapefile')
      const shpDir = path.join(tmpDir, filename + '_shp')
      const p = path.join(tmpDir, filename + '-shp.zip')
      await runCommand('ogr2ogr', ['-if', 'GeoJSON', '-f', 'ESRI Shapefile', '-skipfailures', shpDir, geojsonPath], { env: getOgrEnv() })
      await new Promise<void>((resolve, reject) => {
        const output = fs.createWriteStream(p)
        const archive = new ZipArchive()
        output.on('close', resolve)
        output.on('error', reject)
        archive.on('error', reject)
        archive.pipe(output)
        archive.directory(shpDir, false)
        archive.finalize().catch(reject)
      })
      filePaths.push({ path: p, format: 'shp' })
    }
    if (formats.includes('gpkg')) {
      await log.info('Generating the GeoPackage file')
      const p = path.join(tmpDir, filename + '.gpkg')
      await runCommand('ogr2ogr', ['-if', 'GeoJSON', '-f', 'GPKG', '-skipfailures', p, geojsonPath], { env: getOgrEnv() })
      filePaths.push({ path: p, format: 'gpkg' })
    }
  }

  if (shouldBeStopped) return await logStopped(log)
  await log.step('Uploading attachments')
  for (const { path: filePath, format } of filePaths) {
    if (shouldBeStopped) return await logStopped(log)
    await uploadAttachment({ filePath, format, dataset, datasetHref, label, axios, log })
  }
}

const logStopped = async (log: LogFunctions) => {
  await log.warning('The processing was stopped, the remaining files are not uploaded')
}

export const stop: () => Promise<void> = async () => { shouldBeStopped = true }
