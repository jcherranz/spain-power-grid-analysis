# GitHub Setup

> For AI agents: this file is the source of truth for GitHub bootstrap and push operations for `spain-power-grid-analysis`.

## Repository Target

| Setting | Value |
|---------|-------|
| Owner | `$GITHUB_USERNAME` (fallback: `jcherranz`) |
| Repository | `spain-power-grid-analysis` |
| Visibility | `public` |
| Default branch | `main` |
| Remote URL | `https://github.com/jcherranz/spain-power-grid-analysis.git` |

## Current State

The repository already exists on GitHub with 3 commits on `master`. As part of the professional restart:
- Local branch has been renamed from `master` to `main`
- A `restart` branch has been created for all documentation work
- Remote still tracks `origin/master`

## Environment Assumptions

- `gh` CLI is installed and authenticated.
- `$GITHUB_TOKEN` and `$GITHUB_USERNAME` are available in shell env.
- Remote `origin` is already configured.

## Push Workflow

After the restart branch is complete and merged to `main`:

```bash
# Update remote default branch from master to main
git push origin main
git push origin --delete master
gh repo edit --default-branch main

# Verify
git remote -v
git log --oneline -5
gh repo view "${GITHUB_USERNAME:-jcherranz}/spain-power-grid-analysis" --web
```

## Minimal Push (Current Work)

```bash
# Push restart branch for review
git push -u origin restart

# After review, merge to main
git checkout main
git merge restart
git push origin main
```

## Verification

```bash
git status --short --branch
git remote -v
git log --oneline -5
gh repo view "${GITHUB_USERNAME:-jcherranz}/spain-power-grid-analysis" --web
```

## If `gh` Is Unavailable (API Fallback)

```bash
OWNER="${GITHUB_USERNAME:-jcherranz}"
REPO="spain-power-grid-analysis"

# Update default branch via API
curl -sS -X PATCH "https://api.github.com/repos/${OWNER}/${REPO}" \
  -H "Authorization: token $GITHUB_TOKEN" \
  -H "Accept: application/vnd.github+json" \
  -d '{"default_branch":"main"}'
```

## Commit Scope Guidance

- Commit project files in current state (`code/`, `docs/`, root artifacts).
- Avoid committing environment-specific temp files.
- Keep commit message format: `type: short description` (e.g., `docs: add professional documentation framework`).
