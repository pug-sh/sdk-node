import { execFileSync } from 'node:child_process'
import { readFileSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { readTable, renderGenerated, renderProtocolJson, resolveProtocol } from './protocol.lib.mjs'

// `make protos` runs this after buf generate. It copies each package's minor from the vendored
// version table into protocol.json and writes src/protocol.generated.ts, whose REQUIRES the client
// sends CheckCompatibility as `required_minors`. The table is read through buf's JSON image, which
// names the custom option, so nothing parses .proto text and nothing reads descriptors at run time.

const root = join(dirname(fileURLToPath(import.meta.url)), '..')
const protocolPath = join(root, 'protocol.json')

try {
  const image = execFileSync(
    'buf',
    ['build', '--path', 'proto/public/protocol/v1/table.proto', '--exclude-source-info', '-o', '-#format=json'],
    { cwd: root, encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 },
  )
  const protocol = resolveProtocol(readTable(JSON.parse(image)), JSON.parse(readFileSync(protocolPath, 'utf8')))
  writeFileSync(protocolPath, renderProtocolJson(protocol))
  writeFileSync(join(root, 'src/protocol.generated.ts'), renderGenerated(protocol))
} catch (error) {
  console.error(`gen-protocol: ${error.message}`)
  process.exit(1)
}
