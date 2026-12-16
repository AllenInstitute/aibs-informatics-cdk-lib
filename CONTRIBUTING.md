# Contributing to `aibs-informatics-cdk-lib`

Contributions are welcome and appreciated!

## Types of Contributions

### Reporting Bugs

Report bugs to our [issues page](https://github.com/aibs-informatics-cdk-lib/issues).

If you are reporting a bug, please include:

- Your operating system name and version.
- Any details about your local setup that might be helpful in troubleshooting.
- Detailed steps to reproduce the bug, in the form of a [minimal reproducible example](https://stackoverflow.com/help/minimal-reproducible-example).

### Making Changes

Look through the GitHub issues for bugs, features, and other requests. Most issues will have a label that can help you identify the type of issue.  

### Submitting Feedback

The best way to send feedback is to [create an issue](https://github.com/aibs-informatics-cdk-lib/issues/new) on GitHub.

If you are proposing a feature:

- Explain in detail how it would work.
- Keep the scope as narrow as possible, to make it easier to implement.
- Remember that while contributions are welcome, developer/maintainer time is limited.

## Documentation

### Building the site

```bash
# Serve documentation locally
make docs-serve

# Build documentation
make docs-build
```

### Versioned documentation

The published site keeps one entry per minor release alongside a `dev` build, using [mike](https://github.com/jimporter/mike). The version selector in the site header switches between them.

| URL | Contents |
| --- | --- |
| `/` | Redirect to `latest/` |
| `latest/` | The newest release (an alias for the highest `X.Y`) |
| `X.Y/` | Built from that minor version's most recent release tag |
| `dev/` | Built from the tip of `main` |

Publishing is automatic:

- Pushes to `main` redeploy `dev` (`.github/workflows/publish_docs.yml`).
- A release redeploys its `X.Y` version (the `publish-docs` job in `.github/workflows/release.yml`).
  It builds from the release tag, so published docs match the released code.
  Patch releases refresh their minor version rather than adding an entry.
  Only the newest patch of a minor deploys its docs, and only the highest release moves the `latest` alias.

To preview or publish by hand:

```bash
# Serve every published version, with the version selector
make docs-serve-versions

# List published versions
make docs-versions

# Commit to gh-pages without pushing; add DOCS_PUSH=true to publish
make docs-deploy-dev
make docs-deploy-release DOCS_VERSION=1.1
```

## Releasing

A release takes two GitHub Actions workflows: **Bump Version** tags a new version, and **Release** builds and publishes it from that tag.

### Cutting a release

1. In the **Actions** tab, select **Bump Version** and click **Run workflow** on `main`.
   For a patch on an older minor version, run it on a `release/X.Y.x` branch instead.
   Any other branch is refused.

    | Input | Description | Default |
    | --- | --- | --- |
    | `part` | Semver part to bump (`major`, `minor`, `patch`) | `patch` |
    | `dry-run` | If `true`, bumps the version locally and pushes nothing, so nothing is released | `true` |

2. With `dry-run=false`, it commits the bump and pushes it together with the new `vX.Y.Z` tag in one atomic push.
   If the branch moved in the meantime, neither is pushed; run it again.
   The push uses a short-lived token from the `AllenInstitute Package Release Bot` GitHub App, which is what lets the tag start Release and lets the push bypass the rulesets on `main` and `v*` tags.
   The app's client ID and private key are the `PACKAGE_RELEASE_BOT_CLIENT_ID` variable and `PACKAGE_RELEASE_BOT_PRIVATE_KEY` secret of the repository's `release` environment, which only `main` and `release/*` can use.
3. The tag push starts **Release** (`.github/workflows/release.yml`) on that tag.
   Its jobs:
    1. **Build distribution** builds the sdist and wheel once with `uv build` from the tag.
       It fails unless they are exactly one `aibs_informatics_cdk_lib` wheel and one sdist of the tag's version.
    2. **Create GitHub Release** attaches that build to a GitHub release with auto-generated notes.
       Only the highest version is marked as GitHub's latest release.
    3. Then, independently of each other:
        - **Publish to PyPI** uploads the files attached to the GitHub release, when the repository variable `PUBLISH_TO_PYPI` is `true`.
        - **Publish versioned docs** deploys the docs for the release's minor version when it is the newest patch of that minor, and moves the `latest` docs alias when it is the highest version.
        - **Move the latest tag** calls **Tag Latest** to point the `latest` git tag at the release, when it is the highest version.

A patch on an older minor version still gets its GitHub release, its `X.Y` docs and its PyPI upload, but it leaves every `latest` marker where it is.

### Re-running a release

Every **Release** job is safe to repeat, so the fix for a failed job is to run it again.
Use **Re-run failed jobs** on the run, or run **Release** by hand with **Use workflow from** set to the tag (Tags, then `vX.Y.Z`).
It refuses to run from a branch.
A re-run uses the tag's own copy of the workflows, so it fixes transient failures but not bugs in the workflow itself.
For the same reason, this only works for tags cut after this workflow was added.

Each `latest` marker (GitHub's latest release, the `latest` docs alias and the `latest` git tag) is checked against the repository's tags right before it moves.
Re-running an old release after a newer one therefore never moves anything backwards.

### Publishing to PyPI

Releases publish to PyPI as [`aibs-informatics-cdk-lib`](https://pypi.org/p/aibs-informatics-cdk-lib) through [trusted publishing](https://docs.pypi.org/trusted-publishers/), which uses OIDC instead of an API token.
The trusted publisher on PyPI names the workflow `release.yml` and the environment `pypi`, so neither may be renamed.
The `pypi` environment must allow deployments from tags matching `v*`, because the upload runs on the tag.

The upload is skipped unless the repository variable `PUBLISH_TO_PYPI` (**Settings → Secrets and variables → Actions → Variables**) is `true`.
PyPI accepts a re-upload of an identical file, so retrying a partial upload is safe.
PyPI rejects different bytes under a file name it has seen, even after a deletion, so a published version cannot be replaced; publish a new patch instead.

### Moving the `latest` tag

The **Tag Latest** workflow (`.github/workflows/tag_latest.yml`) points the `latest` git tag at an existing release tag.
**Release** calls it for the highest version.
Run it by hand, with `version` set to a release tag such as `v1.2.3`, to retag a release or roll `latest` back.

### Bumping the version locally

```bash
make install-release
source .venv/bin/activate

# Preview the bump
bump-my-version bump patch --dry-run --verbose
```
