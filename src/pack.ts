import type { ProjectId } from '@pnpm/lockfile.fs';
import type { LockfileWalkerStep } from '@pnpm/lockfile.walker';
import type { DepPath, ProjectManifest } from '@pnpm/types';
import type { Buffer } from 'node:buffer';
import type { ReadStream } from 'node:fs';
import type { Stream, Writable } from 'node:stream';
import type { FileDataInput } from 'zip-stream';
import { randomUUID } from 'node:crypto';
import fs, { createWriteStream } from 'node:fs';
import path from 'node:path';
import process from 'node:process';
import { finished } from 'node:stream/promises';
// import { finished } from 'node:stream/promises';
import { promisify } from 'node:util';
import { readProjectManifest } from '@pnpm/cli-utils';
// import { createExportableManifest } from '@pnpm/exportable-manifest';
import { packlist } from '@pnpm/fs.packlist';
import { runLifecycleHook } from '@pnpm/lifecycle';
import { convertToLockfileFile, readWantedLockfile } from '@pnpm/lockfile.fs';
import { lockfileWalker } from '@pnpm/lockfile.walker';
import yaml from 'js-yaml';
import Packer from 'zip-stream';

interface ManifestInfo {
  dir: string
  manifest: ProjectManifest
}

export interface StreamPackYield {
  originalSize: number
  zippedSize: number
}

export type PackResult = {
  entriesCount: number
  name: string
} & StreamPackYield;

const PREPUBLISH_SCRIPTS = [
  'prepublishOnly',
  'prepack',
  'prepare',
  'postpack',
  'publish',
  'postpublish'
];

function collectDependencies(step: LockfileWalkerStep, collection: Set<DepPath> = new Set()) {
  for (const { depPath, next } of step.dependencies) {
    collection.add(depPath);
    collectDependencies(next(), collection);
  }
  return collection;
}

async function createPublishManifest(dir: string): Promise<ManifestInfo> {
  const { manifest: entryManifest } = await readProjectManifest(dir);
  for (const name of ['prepack', 'prepare']) {
    if (!entryManifest.scripts?.[name]) {
      continue;
    }
    await runLifecycleHook(name, entryManifest, {
      depPath: dir,
      pkgRoot: dir,
      rawConfig: {},
      rootModulesDir: fs.realpathSync(path.join(dir, 'node_modules')),
      stdio: 'inherit',
      unsafePerm: true
    });
  }
  dir = entryManifest.publishConfig?.directory
    ? path.join(dir, entryManifest.publishConfig.directory)
    : dir;
  const { manifest } = await readProjectManifest(dir);
  delete manifest.pnpm;
  delete manifest.publishConfig; // better: whitelist
  delete manifest.devDependencies;
  delete manifest.optionalDependencies;
  for (const script of PREPUBLISH_SCRIPTS) {
    delete manifest.scripts?.[script];
  }
  // const publishManifest = await createExportableManifest(dir, manifest, { catalogs: {}, modulesDir: path.join(dir, 'node_modules') });
  return { dir, manifest };
}

async function getFilesMap({ dir, manifest }: ManifestInfo) {
  const files = await packlist(dir, {
    packageJsonCache: {
      [path.join(dir, 'package.json')]: manifest as Record<string, unknown>
    }
  });
  return new Map(files.map((file) => [file, path.join(dir, file)]));
}

async function* pack(workspaceDirectory: string): AsyncGenerator<[ ReadStream | string, { name: string } ], ProjectManifest> {
  const lockfile = await readWantedLockfile(workspaceDirectory, { ignoreIncompatible: false });
  if (lockfile == null) {
    throw new Error('Couldn\'t read pnpm-lock.yaml');
  }

  const workspaceManifestInfo = await createPublishManifest(workspaceDirectory),
    workspaceDependencies: Map<string, string> = new Map();

  for (const [importerId, importer] of Object.entries(lockfile.importers)) {
    // handle own files
    const { dir, manifest } = importerId === '.' ? workspaceManifestInfo : await createPublishManifest(path.join(workspaceDirectory, importerId)),
      filesMap = await getFilesMap({ dir, manifest });
    workspaceDependencies.set(manifest.name!, importerId);
    // handle dependencies
    if (importer.publishDirectory != null) {
      // everything has possibly changed
      for (const importerId in importer) {
        delete importer[importerId as keyof typeof importer];
      }
      importer.specifiers = {};
    } else {
      delete importer.devDependencies;
      delete importer.optionalDependencies;
    }

    // pack the files that need packing
    for (const [name, source] of filesMap) {
      if (name === 'package.json') {
        yield [JSON.stringify(manifest, null, 2), { name: path.join(importerId, name) }];
      } else {
        yield [fs.createReadStream(source), { name: path.join(importerId, name) }];
      }
    };
  }
  // fix workspace links in lockfile
  for (const [importerId, importer] of Object.entries(lockfile.importers)) {
    if (importer.dependencies == null) {
      continue;
    }
    // assure that workspace:* links point to root package (not publishConfig.directory), as the target are packed
    for (const [name, specifier] of Object.entries(importer.specifiers)) {
      if (specifier.startsWith('workspace:') && importer.dependencies[name]?.startsWith('link:')) {
        importer.dependencies[name] = `link:${path.relative(importerId, workspaceDependencies.get(name)!)}`;
      }
    }
  }
  /* for (const name of ['LICENSE.txt']) {
    await entry(fs.createReadStream(path.join(workspaceDirectory, name)), { name });
  } */

  const packageNames = collectDependencies(lockfileWalker(
      lockfile,
      Object.keys(lockfile.importers) as ProjectId[],
      {}
    ).step),
    strippedLockfile = yaml.dump(convertToLockfileFile({
      importers: lockfile.importers,
      lockfileVersion: lockfile.lockfileVersion,
      packages: Object.fromEntries([...packageNames].map((name) => [name, lockfile.packages![name]]))
    }), {
      blankLines: true,
      lineWidth: -1,
      noCompatMode: true,
      noRefs: true,
      sortKeys: false
    });
  yield [strippedLockfile, { name: 'pnpm-lock.yaml' }];
  return workspaceManifestInfo.manifest;
}

async function* zip<T>(iterator: AsyncGenerator<[Buffer | null | Stream | string, { name: string } & FileDataInput], T>, outStream: Writable): AsyncGenerator<StreamPackYield, T> {
  const archive = new Packer(),
    entry = promisify(archive.entry.bind(archive));
  archive.pipe(outStream);
  console.debug('created zipper, piping');
  while (true) {
    const { done, value } = await iterator.next();
    if (done) {
      archive.finalize();
      console.debug('done zipping');
      return value;
    }
    // console.debug(`adding ${value[1].name}${value[1].type ? ` as ${value[1].type}` : ''}${value[1].type === 'symlink' ? ` to ${value[1].linkname}` : ''}`);
    const result = await entry(value[0], value[1]);
    if (result) {
      yield {
        originalSize: result.getSize(),
        zippedSize: result.getCompressedSize()
      };
    }
  }
}

async function summarize(iterator: AsyncGenerator<StreamPackYield, ProjectManifest>): Promise<PackResult> {
  let entriesCount = 0,
    manifest: ProjectManifest,
    originalSize = 0,
    zippedSize = 0;
  while (true) {
    const { done, value } = await iterator.next();
    if (done) {
      manifest = value;
      break;
    }
    entriesCount++;
    originalSize += value.originalSize;
    zippedSize += value.zippedSize;
  }
  const name = `./${manifest.name?.replace('@', '').replace('/', '-') ?? 'package'}-${manifest.version ?? 0}`;
  return {
    entriesCount,
    name,
    originalSize,
    zippedSize
  };
}

if (import.meta.main) {
  const tmpFilename = `${randomUUID()}.tmp`,
    outStream = createWriteStream(tmpFilename),
    { entriesCount, name, originalSize, zippedSize } = await summarize(zip(pack(process.cwd()), outStream)),
    filename = `${name}.zip`;
  await finished(outStream);
  await fs.promises.rename(tmpFilename, filename);
  // eslint-disable-next-line no-console
  console.info(`\nfilename:      ${filename}\nentries:       ${entriesCount}\noriginal size: ${originalSize}\nzipped size:   ${zippedSize}`); ;
}

export { pack, summarize, zip };
