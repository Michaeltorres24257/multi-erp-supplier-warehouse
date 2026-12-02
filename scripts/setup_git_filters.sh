#!/usr/bin/env bash
# Point this clone at the Power BI clean filter and the pre-commit check.
# Safe to run again: the Git config keys are set to the same commands, and
# the pre-commit hook is rewritten to the same contents.
# Smudge is cat because checkout must not invent a workspace host. The
# working tree keeps the values already on disk; a fresh clone receives
# the placeholders the clean filter stored.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"
cd "${repo_root}"

git config --local filter.dbhost.clean "scripts/dbhost_clean.sh"
git config --local filter.dbhost.smudge "cat"

# Worktrees keep hooks in the common Git directory, not beside a .git file.
# --git-path points at that hooks directory.
hook="$(git rev-parse --git-path hooks/pre-commit)"
mkdir -p "$(dirname "${hook}")"

cat > "${hook}" << 'EOF'
#!/usr/bin/env bash
# Installed by scripts/setup_git_filters.sh. Running that script again
# rewrites this hook to the same contents.
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
exec "${repo_root}/scripts/check_no_secrets.sh"
EOF
chmod +x "${hook}"

echo "Installed the dbhost clean filter and pre-commit secret check for this clone."
