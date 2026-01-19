/* eslint-disable no-console */
import type { Dirent, ReadStream } from 'node:fs';
import type { Readable, Writable } from 'node:stream';
import { Buffer } from 'node:buffer';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream, readdirSync, readlinkSync } from 'node:fs';
import { mkdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import process from 'node:process';
import { finished } from 'node:stream/promises';
import { pack, zip } from './pack.ts';

// import { PassThrough, Writable } from 'node:stream';
// import { packZipFile } from './pack.ts';

const { DEPLOYMENT_PASSWORD, DEPLOYMENT_USER, WEBAPP_NAME } = process.env;

if ([DEPLOYMENT_PASSWORD, DEPLOYMENT_USER, WEBAPP_NAME].includes(undefined)) {
  throw new Error('provide DEPLOYMENT_USER, DEPLOYMENT_PASSWORD and WEBAPP_NAME');
}

const credentials = Buffer.from(`${DEPLOYMENT_USER}:${DEPLOYMENT_PASSWORD}`).toString('base64');

async function* crawlWorkspace(cwd: string, twd: string = '.'): AsyncGenerator<[ null | ReadStream, { linkname?: string, mode?: number, name: string, type?: 'symlink' } ]> {
  let entries: Dirent[] = [];
  try {
    entries = readdirSync(cwd, { withFileTypes: true });
    for (const entry of entries) {
      const source = path.join(cwd, entry.name),
        name = path.join(twd, entry.name);
      if (entry.isDirectory()) {
        yield* crawlWorkspace(source, name);
      } else if (entry.isFile()) {
        yield [createReadStream(source), { name }];
      } else if (entry.isSymbolicLink()) {
        const target = readlinkSync(source);
        yield [null, { linkname: target, mode: 0o120755, name, type: 'symlink' }];
      }
    }
  } catch {}
}

function runPnpmInstall(cwd: string) {
  return new Promise<void>((resolve, reject) =>
    spawn(process.platform === 'win32' ? 'pnpm.cmd' : 'pnpm', ['install', '--prefer-offline', '--prefer-frozen-lockfile'], {
      cwd,
      env: process.env,
      stdio: 'inherit'
    })
      .on('close', (code) => code === 0 ? resolve() : reject(new Error(`pnpm install exited with code ${code}`)))
  );
}

async function createTempDeployment(workspaceDirectory: string, outStream: Writable) {
  const tmpWorkspaceDir = path.join(tmpdir(), randomUUID());
  await mkdir(tmpWorkspaceDir);
  console.debug(`created temp dir ${tmpWorkspaceDir}`);
  try {
    const iterator = pack(workspaceDirectory),
      knownDirectories = new Set<string>();
    while (true) {
      const { done, value } = await iterator.next();
      if (done) {
        console.debug('done copying');
        break;
      }
      if (value != null) {
        const target = path.join(tmpWorkspaceDir, value[1].name),
          dir = path.dirname(target);
        if (!knownDirectories.has(dir)) {
          await mkdir(dir, { recursive: true });
        }
        await writeFile(target, value[0]);
        // await pipeline(value[0], createWriteStream(target));
      }
    }
    await runPnpmInstall(tmpWorkspaceDir);
    const zipIterator = zip(crawlWorkspace(tmpWorkspaceDir), outStream);
    while (true) {
      const { done } = await zipIterator.next();
      if (done) {
        break;
      }
    }
    await finished(outStream);
  } finally {
    console.debug(`cleaning up temp dir ${tmpWorkspaceDir}`);
    await rm(tmpWorkspaceDir, { force: true, recursive: true });
  }
}

async function deploy(body: Readable) {
  // const body = new PassThrough({ allowHalfOpen: false }),
  const response = await fetch(`https://${WEBAPP_NAME}.scm.azurewebsites.net/api/zipdeploy?isAsync=true&author=${path.basename(import.meta.filename)}`, {
    body,
    duplex: 'half',
    headers: {
      Authorization: `Basic ${credentials}`
    },
    method: 'POST'
  });
  if (Math.floor(response.status / 100) !== 2) {
    let error: string;
    try {
      error = await response.text();
    } catch {
      error = `Unexpected return status ${response.status}`;
    }
    throw new Error(error);
  }
  return response.headers.get('Location');
}

if (import.meta.main) {
  console.info(`Deploying app '${WEBAPP_NAME}'`);
  const tmpFile = path.join(tmpdir(), `${randomUUID()}.zip`),
    tmpStream = createWriteStream(tmpFile);
  console.log(`using tmp file ${tmpFile}}`);
  try {
    await createTempDeployment(process.cwd(), tmpStream);
    const location = await deploy(createReadStream(tmpFile));
    console.info('success! See log at ', location);
  } finally {
    console.log(`remving tmp file ${tmpFile}}`);
    await rm(tmpFile);
  }
}

export default deploy;
