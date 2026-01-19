#!/usr/bin/env node

import type { PackResult } from './pack.js';
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream, unlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import process from 'node:process';
import { finished } from 'node:stream/promises';
import { ReadableStream } from 'node:stream/web';
import { pack, summarize, zip } from './pack.js';

const CHECKTIMEOUT = 10_000,
  {
    DEPLOYMENT_TOKEN,
    NODE_ENV
  } = process.env,
  contentDistributionEndpoint = 'https://content-am2.infrastructure.3.azurestaticapps.net';

if (!DEPLOYMENT_TOKEN) {
  throw new Error('Please define a DEPLOYMENT_TOKEN environment variable');
}

const deploymentCorrelationId = randomUUID(),
  environmentName = NODE_ENV === 'development' ? 'preview' : 'default',
  EventInfo = environmentName === 'default'
    ? null
    : {
      // BaseBranch: null,
        EnvironmentName: environmentName,
        // HeadBranch: null,
        IsNamedEnvironment: true,
        IsPullRequest: false
      // PullRequestId: null,
      // PullRequestTitle: null,
      // RepoUrl: null
      };

function createZipHash(filePath: string) {
  const hash = createHash('md5');
  return new Promise((resolve) => {
    createReadStream(filePath)
      .on('data', (data) => {
        hash.update(data);
      })
      .on('end', () => {
        resolve(hash.digest('hex'));
      });
  });
}

async function sendCommand(command: string, body: any) {
  const response = await fetch(`${contentDistributionEndpoint}/api/upload/${command}?apiVersion=v1&deploymentCorrelationId=${deploymentCorrelationId}`, {
    body: body == null ? null : JSON.stringify(body),
    headers: {
      'Authorization': `token ${DEPLOYMENT_TOKEN}`,
      'Content-Type': 'application/json; charset=utf-8'
    },
    method: 'POST'
  });
  if (response.status !== 200) {
    throw new Error(`Received unexpected response code: ${response.status}`);
  }
  return response.json() as Promise<{ errorMessage?: string, response: null | Record<string, any> }>;
}

function uploadFile(zipFileName: string, url: string, contentLength: number) {
  const input = createReadStream(zipFileName),
    zipUploadRequest = new Request(url, {
      body: ReadableStream.from(input),
      duplex: 'half',
      headers: {
        'Content-Length': contentLength.toString(),
        'Content-Type': 'application/octet-stream',
        'x-ms-blob-type': 'BlockBlob',
        'x-ms-version': '2020-08-04'
      },
      method: 'PUT'
    });
  return fetch(zipUploadRequest.url, zipUploadRequest);
}

async function createPackages() {
  const outStream = createWriteStream(path.resolve(tmpdir(), `${deploymentCorrelationId}-app.zip`)),
    app: PackResult = await summarize(zip(pack(process.cwd()), outStream)),
    api = undefined as PackResult | undefined; // not used here
  await finished(outStream);
  return { api, app };
}

async function createUploadInfo(app: PackResult, api?: PackResult) {
  const uploadInfo: Record<string, any> = {
    // ApiContentHash: null,
    ApiSizeInBytes: 0,
    AppFileCount: 0,
    BackendStartupCommandType: 0,
    ConfiguredRoles: [],
    DefaultFileType: 'index.html',
    DeploymentProvider: 'Custom',
    // FunctionLanguage: null,
    // FunctionLanguageVersion: null,
    HasDataApiFiles: false,
    HasFunctions: false,
    HasRoutes: false,
    MaxSingleFileSizeInBytes: 0,
    ServerRenderFramework: 'StaticWebApp',
    ShouldDeployToWebApp: false,
    TotalAppSizeInBytes: 0
  };
  uploadInfo.AppFileCount = app.entriesCount;
  uploadInfo.TotalAppSizeInBytes = app.originalSize;

  if (api != null) {
    uploadInfo.ApiContentHash = await createZipHash(api.filename);
    uploadInfo.ApiSizeInBytes = api.zippedSize;
    uploadInfo.FunctionLanguage = 'node';
    uploadInfo.FunctionLanguageVersion = '24';
    uploadInfo.HasFunctions = true;
  }
  return uploadInfo;
}

async function uploadingPackages(uploadInfo: Record<string, any>, app: PackResult, api?: PackResult) {
  const validateTokenResponse = await sendCommand('validateapitoken', EventInfo);
  if (validateTokenResponse.response == null) {
    throw new Error(`Failed to validate token: ${validateTokenResponse.errorMessage}`);
  }

  let PollingInfo = null,
    deploymentStatus = null;
  const uploadRequestResponse = await sendCommand('request', {
    EventInfo,
    PollingInfo,
    UploadInfo: {
      ...uploadInfo,
      Status: 'RequestingUpload'
    }
  });
  if (uploadRequestResponse.response == null) {
    throw new Error(`Failed to request upload: ${uploadRequestResponse.errorMessage}`);
  }
  PollingInfo = uploadRequestResponse.response.pollingInfo;

  if (api != null && uploadRequestResponse.response.packageUris.api !== '') {
    console.debug('uploading api zip');
    const response = await uploadFile(api.filename, uploadRequestResponse.response.packageUris.api, api.zippedSize);
    console.debug('status = ', response.status);
  }

  if (uploadRequestResponse.response.packageUris.app !== '') {
    console.debug('uploading app zip');
    const response = await uploadFile(app.filename, uploadRequestResponse.response.packageUris.app, app.zippedSize);
    console.debug('status = ', response.status);
  }

  console.debug('updating Static Web App status');
  await sendCommand('updatestatus', {
    EventInfo,
    PollingInfo,
    UploadInfo: {
      ...uploadInfo,
      Status: 'Succeeded'
    }
  });
  for (let index = 0; index < 5; index++) {
    const checkStatusResponse = await sendCommand('checkstatus', PollingInfo);
    deploymentStatus = checkStatusResponse.response?.deploymentStatus;
    if (deploymentStatus === 'Succeeded') {
      console.debug(`${checkStatusResponse.response!.siteUrl} deployed!`);
      break;
    } else if (deploymentStatus !== 'InProgress') {
      throw new Error(`unknown deployment status ${checkStatusResponse.response?.deploymentStatus ?? 'undefined'}`);
    }
    console.debug(`Deployment in progress. Checking in ${CHECKTIMEOUT / 1000}s again...`);
    await new Promise((resolve) => setTimeout(resolve, CHECKTIMEOUT));
  }
}

if (import.meta.main) {
  const { api, app } = await createPackages(),
    uploadInfo = createUploadInfo(app, api);
  try {
    await uploadingPackages(uploadInfo, app, api);
  } finally {
    for (const pkg of [api, app]) {
      if (pkg != null) {
        unlinkSync(pkg.filename);
        console.debug(`temporary zip deleted from ${pkg.filename}`);
      }
    }
  }
}

export { createPackages, createUploadInfo, uploadingPackages };
