#!/usr/bin/env bash
# Fork only: rebase the fork commits onto $1 (default upstream/main) and resolve the
# conflicts that come back with every upstream release instead of stopping:
#   uv.lock       upstream version, then `uv lock` (adds the fork's dependencies)
#   CHANGELOG.md  both sides, the fork's lines first (stay under "Unreleased")
#   openapi.json  upstream wins in conflicting hunks (only the version line in practice)
# Each resolution is reported as a warning and in the job summary. A conflict in any
# other file still aborts the rebase and fails, because it needs a real decision.
set -euo pipefail
onto=${1:-upstream/main}
summary=${GITHUB_STEP_SUMMARY:-/dev/stdout}
tmp=$(mktemp -d)

report() {
  echo "::warning::$1"
  echo "- $1" >>"$summary"
}

if git rebase "$onto"; then
  exit 0
fi

while :; do
  conflicted=$(git diff --name-only --diff-filter=U)
  if [ -z "$conflicted" ]; then
    echo "::error::Rebase stopped without a merge conflict."
    git rebase --abort
    exit 1
  fi
  commit=$(git log -1 --format='%h %s' REBASE_HEAD)
  for f in $conflicted; do
    case "$f" in
      uv.lock)
        git checkout --ours -- uv.lock
        uv lock --quiet
        ;;
      CHANGELOG.md | openapi.json)
        git show ":1:$f" >"$tmp/base" 2>/dev/null || : >"$tmp/base"
        git show ":2:$f" >"$tmp/upstream"
        git show ":3:$f" >"$tmp/fork"
        if [ "$f" = CHANGELOG.md ]; then
          git merge-file --union "$tmp/fork" "$tmp/base" "$tmp/upstream"
          cp "$tmp/fork" "$f"
        else
          git merge-file --ours "$tmp/upstream" "$tmp/base" "$tmp/fork"
          cp "$tmp/upstream" "$f"
        fi
        ;;
      *)
        echo "::error::Rebase conflict in $f ($commit). Resolve locally and push."
        echo "- **Conflict in \`$f\`** ($commit): resolve locally and push." >>"$summary"
        git rebase --abort
        exit 1
        ;;
    esac
    git add -- "$f"
    report "Resolved rebase conflict in $f automatically ($commit)."
  done
  if GIT_EDITOR=true git rebase --continue; then
    exit 0
  fi
done
