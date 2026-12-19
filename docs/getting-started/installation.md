# Installation

## Requirements

- Python 3.10 or higher
- AWS CDK CLI (optional, for synthesis and deployment)

## Installing from PyPI

```bash
pip install aibs-informatics-cdk-lib
```

## Pre-releases

Ahead of some releases, a pre-release such as `1.5.0a1` (alpha), `1.5.0b1` (beta) or `1.5.0rc1` (release candidate) is published to PyPI for early testing.
pip and uv never pick a pre-release unless you ask for one, so the command above always installs the newest final release.
To try a pre-release:

```bash
# A specific pre-release
pip install aibs-informatics-cdk-lib==1.5.0a1

# The newest version, pre-releases included
pip install --pre --upgrade aibs-informatics-cdk-lib
uv add --prerelease allow --upgrade-package aibs-informatics-cdk-lib aibs-informatics-cdk-lib
```

Without `--upgrade` (pip) or `--upgrade-package` (uv), an installed or locked final release is kept, because it already satisfies the requirement.

In a uv project, the following in `pyproject.toml` allows pre-releases for every resolve:

```toml
[tool.uv]
prerelease = "allow"
```

An existing `uv.lock` keeps its version until you run `uv lock --upgrade-package aibs-informatics-cdk-lib`.

Pre-releases have no versioned docs of their own; the `dev` docs follow `main`.
Pin a final release for anything you depend on.

## Installing with Development Dependencies

For development work, install with the `dev` extras:

```bash
pip install aibs-informatics-cdk-lib[dev]
```

This includes:

- Testing utilities
- Type checking tools (mypy)
- Documentation tools (mkdocs)

## Installing from Source

Clone the repository and install in development mode:

```bash
git clone https://github.com/AllenInstitute/aibs-informatics-cdk-lib.git
cd aibs-informatics-cdk-lib
make install
```

## Dependencies

This library depends on:

- `aibs-informatics-core` - Core utilities and data models
- `aibs-informatics-aws-utils` - AWS service utilities
- `aws-cdk-lib` - AWS CDK core library
- `constructs` - CDK constructs base library
- `pydantic` - Data validation

## Verifying Installation

```python
import aibs_informatics_cdk_lib
print(aibs_informatics_cdk_lib.__version__)
```
