# Release 3.0.0

[README](../README.md) · [Changelog](../CHANGELOG.md) · [Release notes](releases/v3.0.0.md)

Push the release commit and tag to GitHub first, then publish that source to npm. This keeps the package associated with an available source revision. The optional GitHub Release announcement comes after npm publication.

## Prepare and verify

Version `3.0.0` must match in `package.json` and both root version fields of `package-lock.json`. This is a major release because public consistency settings were removed and log cursor indexes became optional. Review the [migration guide](migration-v3.md) and the working diff before committing.

From the package root, with dependencies installed:

```powershell
npm run prepack
npm run test:e2e
```

`prepack` runs source/test type checks, the full test suite with coverage thresholds, the build, and runtime/declaration checks against the built package. The separate `test:e2e` uses the public Mirror Node. Preserve the existing coverage thresholds.

Verify same-timestamp continuation, omitted initial indexes, empty-window boundaries, catch-up across gaps, retry/cancellation, checkpoint persistence, and lifecycle replacement. Documentation must distinguish routine forward polling from retry/restart replay and apply the two-hour empty-window margin only to topic-filtered log queries.

## Inspect an archive

After the checks pass, pack locally without repeating them:

```powershell
$releaseDir = Join-Path $env:TEMP ("hedera-event-sync-3.0.0-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $releaseDir | Out-Null
$packJson = npm pack --ignore-scripts --json --pack-destination $releaseDir
if ($LASTEXITCODE -ne 0) { throw "npm pack failed" }
$packJson | Set-Content -LiteralPath (Join-Path $releaseDir 'pack.json')
$pack = @($packJson | ConvertFrom-Json)[0]
$tarball = Join-Path $releaseDir $pack.filename
$pack | Select-Object name, version, filename, size, shasum, integrity
$pack.files | Select-Object path, size
```

Check that every exported JavaScript/declaration file is included, along with the README, license, changelog, migration guide, and release notes. Temporary files, credentials, tests, and `node_modules` must not be included. Repack after any source, metadata, or documentation change.

For an installed-package check, install this archive into a separate temporary npm project. Copy `test/package-smoke.mjs` and `test/package-types.mts` there and install TypeScript `5.4.5` plus `@types/node@18`. Run the runtime fixture with the current Node version and Node `18.20.8`, then check the type fixture with `--strict --exactOptionalPropertyTypes --target ES2022 --module NodeNext --moduleResolution NodeNext --types node --noEmit`. Keep the archive integrity and check results locally.

## Commit and push with GitHub Desktop

1. Select the `hedera-event-sync` repository and `main` branch. Use **Fetch origin** to check for remote changes; reconcile and revalidate any changes before releasing.
2. Include the complete release diff, including `ForwardPaginator.ts`, the new tests, updated manifests, migration guide, and release notes. The deleted replay paginator and its tests belong to this change too. `dist`, `.tmp`, coverage, and tarballs are ignored.
3. Use this Summary:

   ```text
   feat!: introduce forward-only synchronization in v3.0.0
   ```

   Use this Description:

   ```text
   Replace recurring overlap sweeps with forward pagination and drain pending pages and historical windows before returning to polling.

   Resume log requests after the accepted timestamp/index pair, preserving absent indexes for inclusive boundaries. Apply an internal two-hour empty-window margin only to topic-filtered queries; keep unfiltered single-contract logs and transactions open-ended.

   Update regression tests, documentation, migration guidance, and package metadata for 3.0.0.

   BREAKING CHANGE: remove overlap/finality options and ReadConsistency; log cursor indexes are optional and checkpoint storage must preserve absence.
   ```

4. Click **Commit to main**. In **History**, right-click the release commit, choose **Create Tag**, and enter `v3.0.0`.
5. Click **Push origin**. Confirm the commit and `v3.0.0` tag are visible on GitHub before publishing to npm.

## Publish to npm

From this package's directory, first check the working tree and account:

```powershell
git status --short
npm whoami --registry=https://registry.npmjs.org/
```

The working tree should be clean. If login is needed, run `npm login --registry=https://registry.npmjs.org/` using an account with publish access. Then publish:

```powershell
npm publish --access public --tag latest --registry=https://registry.npmjs.org/
```

Publishing from the directory runs the package's `prepack` checks again. Complete npm's authentication prompts. Do not use `--ignore-scripts` for publication.

Verify the result:

```powershell
npm view @davincigraph/hedera-event-sync@3.0.0 version --registry=https://registry.npmjs.org/
npm view @davincigraph/hedera-event-sync dist-tags --json --registry=https://registry.npmjs.org/
```

The published version and `latest` should both be `3.0.0`. If publication has an uncertain outcome, check these values before retrying: an npm version cannot be overwritten.

## Announce the GitHub Release

After npm verification, open the repository's **Releases** page and draft a release from tag `v3.0.0`. Use title **v3.0.0 — Forward reading and continuous catch-up** and paste [the release notes](releases/v3.0.0.md). Publish it as the latest release. No binary attachment is required.

Official references: [GitHub Desktop commits](https://docs.github.com/en/desktop/making-changes-in-a-branch/committing-and-reviewing-changes-to-your-project-in-github-desktop), [Desktop tags](https://docs.github.com/en/desktop/managing-commits/managing-tags-in-github-desktop), [npm publish](https://docs.npmjs.com/cli/v11/commands/npm-publish/), and [npm lifecycle scripts](https://docs.npmjs.com/cli/v11/using-npm/scripts/).
