import pytest

# What `git rev-parse --local-env-vars` lists: variables that point git at a specific repository.
# Git exports some of them to hooks and to `git rebase --exec` commands.
_GIT_REPO_ENV_VARS = (
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_CONFIG",
    "GIT_CONFIG_PARAMETERS",
    "GIT_CONFIG_COUNT",
    "GIT_OBJECT_DIRECTORY",
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_IMPLICIT_WORK_TREE",
    "GIT_GRAFT_FILE",
    "GIT_INDEX_FILE",
    "GIT_NO_REPLACE_OBJECTS",
    "GIT_REPLACE_REF_BASE",
    "GIT_PREFIX",
    "GIT_SHALLOW_FILE",
    "GIT_COMMON_DIR",
)


@pytest.fixture(autouse=True)
def isolate_git_from_enclosing_repo(monkeypatch):
    """Keep tests that run git in a temporary directory out of the repository running pytest.

    When pytest runs from a git hook or `git rebase --exec`, an inherited GIT_DIR would point
    `git init`, `git config` and `git commit` in a test at that repository instead.
    """
    for name in _GIT_REPO_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
