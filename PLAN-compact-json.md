# Plan — un seul transport : `format=compact-json`

**À appliquer après la release data-fair contenant `#777`** (commit `02f027d61`, présent dans
`origin/master` depuis le 11/12/2026, absent du tag `v6.23.1`). Avant d'appliquer, vérifier :

```bash
git -C ../data-fair tag --contains 02f027d61
```

(ou que la version publiée de data-fair est > `6.23.1`).

Contrat du format : `data-fair/docs/architecture/compact-json.md`.

## Principe

Remplacer les **deux** transports actuels de `lib/fetch.ts` (CSV pour les colonnes scalaires, JSON pour
les objets/non typés) par `format=compact-json` seul :

- ~9 % d'octets de plus que le CSV (mesure de bench), pour un throttle quasi identique ;
- `JSON.parse` natif au lieu de `csv-parse/sync` + un callback `cast` par cellule : le coût de parse
  client s'effondre, et le serveur économise la sérialisation CSV JIT ;
- les objets (geoshape, colonnes non typées) gardent leur type JSON : plus de cas particulier ;
- `total` sur la ligne 1 : la requête `countLines` supplémentaire du transport CSV disparaît.

Le CSV ne reste que comme **format d'export** (pipeline de sortie `csv-stringify`), pas comme transport.

## Changements

### `lib/fetch.ts`

- `buildLinesUrl` : poser `urlObj.searchParams.set('format', 'compact-json')` (plus de branche CSV, plus
  de `header=false`).
- `fetchAndWriteData` : un seul parseur, avec repli de forme pour les instances anciennes (un `format`
  inconnu retombe silencieusement sur JSON, sans erreur) :

```ts
const doc = res.data
let results: Record<string, any>[] = doc.results // legacy : format inconnu => JSON
if (doc.rows) {
  const keys = doc.columns as string[]
  results = doc.rows.map((values: any[]) => {
    const line: Record<string, any> = {}
    for (let i = 0; i < keys.length; i++) line[keys[i]] = values[i]
    return line
  })
}
url = doc.next
total ??= doc.total
```

- Supprimer `canFetchCsv`, `parseCsvPage`, `nextFromLinkHeader`, la branche CSV et l'appel `countLines`
  dans le fetch. **Garder** `countLines` (utilisé par le contrôle de limite xlsx dans `lib/execute.ts`).
- Garder le contrôle d'origine sur `next` (l'URL vient de la réponse).
- `transformLine` n'a pas besoin de changer : les valeurs `null` sont déjà ramenées à `undefined` pour les
  champs exportés.

### `package.json`

- Retirer `csv-parse` (il ne servait qu'au transport). Garder `csv-stringify` (sortie CSV).

### Tests

- `test-it/lines-mock.ts` : remplacer la branche CSV par une page compact-json (`{ total, columns, rows,
  next }`) ; conserver un cas JSON legacy (`results`) pour le repli.
- `test-it/fetch.test.ts` : mettre à jour les cas (URL `format=compact-json`, parse `columns`/`rows`,
  `next`, `total`, repli `results`). Supprimer les cas CSV devenus inutiles.
- `test-it/run.test.ts`, `stop.test.ts` : vérifier qu'ils n'injectent pas de `format=csv` attendu.

### Documentation

- `README.md` : réécrire la puce « Streamed pagination » (un seul transport, plus de comparaison CSV).
- Commentaire d'en-tête de `lib/fetch.ts` : idem.

## Compatibilité / dette

- Le repli `doc.results` est à supprimer quand la version minimale de data-fair supportée embarque
  compact-json. Le laisser tel quel d'ici là (sinon le plugin casse sur les instances non mises à jour).
- Corps coupé (règle 8 du contrat) : `JSON.parse` échoue. Vérifier si le retry axios du contexte rejoue
  une erreur de parse après un 200 ; si non, le run échoue proprement avec une erreur (comportement
  attendu par le contrat).

## Risques

- Format encore « unofficial » côté doc API data-fair (documenté mais pas listé dans le contrat public) :
  surveiller le nom du `format` avant la release.
- Peu d'instances auront compact-json au début : le repli de forme reste indispensable un moment.
