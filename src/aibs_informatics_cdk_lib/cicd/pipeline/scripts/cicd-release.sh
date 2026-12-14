#!/bin/bash

#################################################################
#                   CI/CD Release Script
#  Description:
#   Purpose of this script is to facilitate submit Pull Requests
#   from a source branch/commit to a destination branch.
#
# Input Environment Variables:
#
#   All are required, because the script runs with `set -u`. An empty value
#   turns an optional section off.
#
#   CICD_RELEASE_SOURCE_ENV_TYPE:
#       Environment Type of source branch
#   CICD_RELEASE_TARGET_ENV_TYPE:
#       Environment Type of target branch
#   CICD_RELEASE_TARGET_BRANCH:
#       Target branch to submit pull request into
#   CICD_RELEASE_REVIEWER:
#       Reviewers for the PR
#   CICD_RELEASE_REPOSITORY:
#       Source repository in owner/repo format (used for GitHub API calls)
#   CICD_RELEASE_CHECKLIST:
#       Newline-separated checklist items. When empty, no Checklist section
#       is rendered.
#   CICD_RELEASE_EXTRA_SECTIONS_JSON:
#       JSON object mapping section-heading -> markdown-body for extra
#       PR-body sections. "{}" or empty renders none.
#   CICD_RELEASE_LLM_MODEL_ID:
#       Bedrock inference profile ID. When non-empty, prepend a
#       Bedrock-generated summary above the release notes.
#
# Derived Variables:
#
#   CICD_RELEASE_SOURCE_COMMIT:
#       Commit being promoted. Set from CODEBUILD_RESOLVED_SOURCE_VERSION.
#   CICD_RELEASE_CANDIDATE_BRANCH:
#       Branch pushed for the PR head: candidate/$CICD_RELEASE_TARGET_BRANCH.

###################################

# Fail on unset variables, so a renamed or misspelled input is not read as empty.
set -u

export CICD_RELEASE_SOURCE_COMMIT=$CODEBUILD_RESOLVED_SOURCE_VERSION
export CICD_RELEASE_CANDIDATE_BRANCH="candidate/$CICD_RELEASE_TARGET_BRANCH"

echo "==> CI/CD Release Inputs:"
echo "==> CICD_RELEASE_SOURCE_ENV_TYPE = $CICD_RELEASE_SOURCE_ENV_TYPE"
echo "==> CICD_RELEASE_TARGET_ENV_TYPE = $CICD_RELEASE_TARGET_ENV_TYPE"
echo "==> CICD_RELEASE_SOURCE_COMMIT = $CICD_RELEASE_SOURCE_COMMIT"
echo "==> CICD_RELEASE_CANDIDATE_BRANCH = $CICD_RELEASE_CANDIDATE_BRANCH"
echo "==> CICD_RELEASE_TARGET_BRANCH = $CICD_RELEASE_TARGET_BRANCH"
echo "==> CICD_RELEASE_REVIEWER = $CICD_RELEASE_REVIEWER"
echo "==> CICD_RELEASE_REPOSITORY = $CICD_RELEASE_REPOSITORY"
echo "==> CICD_RELEASE_LLM_MODEL_ID = $CICD_RELEASE_LLM_MODEL_ID"

export CICD_RELEASE_GIT_MESSAGE="$(git log -1 --pretty=%B)"
export CICD_RELEASE_GIT_AUTHOR="$(git log -1 --pretty=%an)"
export CICD_RELEASE_GIT_AUTHOR_EMAIL="$(git log -1 --pretty=%ae)"
export CICD_RELEASE_GIT_COMMIT="$(git log -1 --pretty=%H)"
export CICD_RELEASE_GIT_SHORT_COMMIT="$(git log -1 --pretty=%h)"

echo "==> CICD_RELEASE_GIT_MESSAGE = $CICD_RELEASE_GIT_MESSAGE"
echo "==> CICD_RELEASE_GIT_AUTHOR = $CICD_RELEASE_GIT_AUTHOR"
echo "==> CICD_RELEASE_GIT_AUTHOR_EMAIL = $CICD_RELEASE_GIT_AUTHOR_EMAIL"
echo "==> CICD_RELEASE_GIT_COMMIT = $CICD_RELEASE_GIT_COMMIT"
echo "==> CICD_RELEASE_GIT_SHORT_COMMIT = $CICD_RELEASE_GIT_SHORT_COMMIT"
echo


echo "Verify gh command is on PATH"

if ! command -v gh &> /dev/null; then
    echo "==! Could not find gh command on PATH. EXITING"
    exit 1
fi

echo
echo "==> Promoting commits up to $CICD_RELEASE_GIT_SHORT_COMMIT to release candidate branch."
echo "==> Release candidate branch: $CICD_RELEASE_CANDIDATE_BRANCH"

echo "[command] git checkout -B $CICD_RELEASE_CANDIDATE_BRANCH $CICD_RELEASE_SOURCE_COMMIT"
git checkout -B $CICD_RELEASE_CANDIDATE_BRANCH $CICD_RELEASE_SOURCE_COMMIT
echo "[command] git push --set-upstream --force"
git push --set-upstream --force origin $CICD_RELEASE_CANDIDATE_BRANCH

CICD_RELEASE_DATE=$(date '+%Y-%m-%d')
CICD_RELEASE_PR_TITLE="Release $CICD_RELEASE_SOURCE_ENV_TYPE -> $CICD_RELEASE_TARGET_ENV_TYPE ($CICD_RELEASE_DATE)"

# Every run tags its promoted commit. A release PR's notes start from the
# newest tag included in the last merged release PR.
CICD_RELEASE_TAG_NAMESPACE="cicd-release/$CICD_RELEASE_TARGET_BRANCH"
CICD_RELEASE_NEW_TAG="$CICD_RELEASE_TAG_NAMESPACE/$CICD_RELEASE_DATE-$CICD_RELEASE_GIT_SHORT_COMMIT"

CICD_RELEASE_PR_MESSAGE_FILE=$(mktemp)


###################################
# PR body rendering helpers
###################################

render_header() {
    cat <<EOF
# Release
## Release Summary
| Release Attribute | Value |
| --- | --- |
| Target Branch | $CICD_RELEASE_TARGET_BRANCH |
| Source Branch | $CICD_RELEASE_CANDIDATE_BRANCH ($CICD_RELEASE_GIT_SHORT_COMMIT) |
| Date          | $(date '+%Y-%m-%d %H:%M:%S') |

EOF
}

# Based on what the last merged release PR shipped, so tags from runs whose PR
# was closed unmerged are skipped and the base stays fixed while a PR is open.
# Only one PR per head and base can be open, so the newest merged one is the
# last release. Its head is a source commit, which squash and rebase merges
# leave intact.
resolve_previous_release_tag() {
    local last_released_commit
    last_released_commit=$(gh pr list --state merged \
        --base "$CICD_RELEASE_TARGET_BRANCH" \
        --head "$CICD_RELEASE_CANDIDATE_BRANCH" \
        --limit 1 --json headRefOid --jq '.[0].headRefOid // empty' 2>/dev/null)
    [[ -n "$last_released_commit" ]] || return 0
    git describe --tags --abbrev=0 --match "$CICD_RELEASE_TAG_NAMESPACE/*" \
        "$last_released_commit" 2>/dev/null
}

# Fallback used whenever GitHub's generate-notes endpoint can't be reached
# (repo unconfigured, API error, etc.). Range is the previous release tag (or
# the target branch tip on the first release) up to the promoted commit.
render_release_notes_git_log() {
    local since="$1"
    local range
    if [[ -n "$since" ]]; then
        range="$since..$CICD_RELEASE_SOURCE_COMMIT"
    else
        range="origin/$CICD_RELEASE_TARGET_BRANCH..$CICD_RELEASE_SOURCE_COMMIT"
    fi
    git log "$range" --pretty=format:"- %s (%h) -- @%an" --no-merges 2>/dev/null \
        || echo "_(no commits found)_"
}

render_release_notes_body() {
    if [[ -z "$CICD_RELEASE_REPOSITORY" ]]; then
        echo "_Repository not configured; falling back to git log:_"
        echo
        render_release_notes_git_log "$CICD_RELEASE_BASE_TAG"
        return
    fi

    local previous_tag="$CICD_RELEASE_BASE_TAG"

    # Fall back on git log so GitHub's generate-notes doesn't auto-select a strategy
    if [[ -z "$previous_tag" ]]; then
        echo "_No previous release tag found; listing all commits up to the promoted revision:_"
        echo
        render_release_notes_git_log ""
        return
    fi

    local notes_json notes_body
    # On HTTP errors gh api prints the error JSON to stdout, so check the exit status.
    if ! notes_json=$(gh api --method POST "repos/$CICD_RELEASE_REPOSITORY/releases/generate-notes" \
        -f "tag_name=$CICD_RELEASE_NEW_TAG" \
        -f "target_commitish=$CICD_RELEASE_SOURCE_COMMIT" \
        -f "previous_tag_name=$previous_tag" 2>/dev/null); then
        echo "_GitHub release-notes API unavailable; falling back to git log:_"
        echo
        render_release_notes_git_log "$previous_tag"
        return
    fi

    notes_body=$(jq -r '.body // empty' <<< "$notes_json")
    if [[ -z "$notes_body" ]]; then
        echo "_No changes since previous release ($previous_tag)._"
        return
    fi

    echo "_Changes since $previous_tag._"
    echo
    echo "$notes_body"
}

render_llm_summary() {
    [[ -n "$CICD_RELEASE_LLM_MODEL_ID" ]] || return 0

    if ! command -v aws &> /dev/null; then
        echo "==! aws CLI not found; skipping LLM summary." >&2
        return 0
    fi

    local notes_body="$1"
    [[ -n "$notes_body" ]] || return 0

    local model_id="${CICD_RELEASE_LLM_MODEL_ID}"

    local request_file response_file
    request_file=$(mktemp)
    response_file=$(mktemp)

    jq -n --arg notes "$notes_body" '{
        anthropic_version: "bedrock-2023-05-31",
        max_tokens: 500,
        messages: [{
            role: "user",
            content: ("Summarize this software release in 1-2 paragraphs for a deployment PR description. Focus on themes and user-facing impact. Do not restate the bullet list verbatim. Release contents:\n\n" + $notes)
        }]
    }' > "$request_file"
    if aws bedrock-runtime invoke-model \
        --model-id "$model_id" \
        --body "fileb://$request_file" \
        --content-type application/json \
        "$response_file" &> /dev/null; then
        local summary
        summary=$(jq -r '.content[0].text // empty' "$response_file" 2>/dev/null)
        if [[ -n "$summary" ]]; then
            echo "## Summary"
            echo
            echo "$summary"
            echo
        fi
    else
        echo "==! Bedrock invoke failed; skipping LLM summary." >&2
    fi

    rm -f "$request_file" "$response_file"
}

render_checklist() {
    [[ -n "$CICD_RELEASE_CHECKLIST" ]] || return 0

    echo "## Checklist"
    echo
    while IFS= read -r item; do
        [[ -n "$item" ]] && echo "- [ ] $item"
    done <<< "$CICD_RELEASE_CHECKLIST"
    echo
}

render_extra_sections() {
    [[ -n "$CICD_RELEASE_EXTRA_SECTIONS_JSON" ]] || return 0
    [[ "$CICD_RELEASE_EXTRA_SECTIONS_JSON" == "{}" ]] && return 0

    local headings
    headings=$(jq -r 'keys_unsorted[]' <<< "$CICD_RELEASE_EXTRA_SECTIONS_JSON" 2>/dev/null) || return 0

    while IFS= read -r heading; do
        [[ -n "$heading" ]] || continue
        local body
        body=$(jq -r --arg h "$heading" '.[$h]' <<< "$CICD_RELEASE_EXTRA_SECTIONS_JSON")
        echo "## $heading"
        echo
        echo "$body"
        echo
    done <<< "$headings"
}

###################################
# Compose PR body
###################################

CICD_RELEASE_BASE_TAG=$(resolve_previous_release_tag)
echo "==> Release notes base tag: '${CICD_RELEASE_BASE_TAG}'"

RELEASE_NOTES_BODY=$(render_release_notes_body)

{
    render_header
    render_llm_summary "$RELEASE_NOTES_BODY"
    echo "## Release Notes"
    echo
    echo "This release includes changes up to $CICD_RELEASE_GIT_SHORT_COMMIT."
    echo
    echo "$RELEASE_NOTES_BODY"
    echo
    render_checklist
    render_extra_sections
} > "$CICD_RELEASE_PR_MESSAGE_FILE"


echo "==> Checking for open Pull Requests..."
EXISTING_PR_NUMBER=$(gh pr list -B $CICD_RELEASE_TARGET_BRANCH --head "$CICD_RELEASE_CANDIDATE_BRANCH" -L 1 | cut -f1)

if [[ ! -z $EXISTING_PR_NUMBER ]]; then
    echo "==> Pull Request already exists ($EXISTING_PR_NUMBER). Updating..."

    # PR history capped at one level to avoid quadratic blowup in PR body size
    PREVIOUS_BODY=$(gh pr view "$EXISTING_PR_NUMBER" --json body | jq -r '.body')
    PREVIOUS_BODY=$(awk '/<!-- cicd-release:history-below -->/{exit} {print}' <<< "$PREVIOUS_BODY")
    {
        echo ""
        echo "<!-- cicd-release:history-below -->"
        echo "---"
        echo "# Previous Revision"
        echo "---"
        echo ""
        printf '%s\n' "$PREVIOUS_BODY"
    } >> "$CICD_RELEASE_PR_MESSAGE_FILE"

    if ! gh pr edit $EXISTING_PR_NUMBER \
        --title "$CICD_RELEASE_PR_TITLE" \
        --body-file $CICD_RELEASE_PR_MESSAGE_FILE; then
        echo "==! Failed to update Pull Request $EXISTING_PR_NUMBER. EXITING" >&2
        exit 1
    fi

else

    echo "==> Creating new Pull Request"

    # Only pass --reviewer when reviewers are configured; gh errors on an empty value.
    # The array expansion below is safe under `set -u` in bash older than 4.4.
    reviewer_args=()
    if [[ -n "$CICD_RELEASE_REVIEWER" ]]; then
        reviewer_args=(--reviewer "$CICD_RELEASE_REVIEWER")
    fi

    if ! gh pr create \
        --base $CICD_RELEASE_TARGET_BRANCH \
        --title "$CICD_RELEASE_PR_TITLE" \
        --body-file "$CICD_RELEASE_PR_MESSAGE_FILE" \
        ${reviewer_args[@]+"${reviewer_args[@]}"}; then
        echo "==! Failed to create Pull Request. EXITING" >&2
        exit 1
    fi
fi


###################################
# Tag the promoted revision
###################################
# Tagged on the source commit so the next release finds it with
# `git tag --merged`, whichever merge strategy the promotion PR uses.
echo
echo "==> Tagging promoted revision: $CICD_RELEASE_NEW_TAG -> $CICD_RELEASE_GIT_SHORT_COMMIT"
git tag -f "$CICD_RELEASE_NEW_TAG" "$CICD_RELEASE_SOURCE_COMMIT"
if git push -f origin "refs/tags/$CICD_RELEASE_NEW_TAG"; then
    echo "==> Pushed release tag $CICD_RELEASE_NEW_TAG"
else
    echo "==! Failed to push release tag $CICD_RELEASE_NEW_TAG; next release's notes range may be wider than intended." >&2
fi
