#!/usr/bin/env bash
# Create lakeview_daily, or reset it if that name already exists.
# Reset keeps one job id across deploys, so a second run does not leave a duplicate job.
# The token is sent only in the Authorization header and is never printed.
set -euo pipefail

missing=0
for var in DATABRICKS_HOST DATABRICKS_TOKEN GIT_FOLDER ALERT_EMAIL; do
  if [[ -z "${!var:-}" ]]; then
    echo "Missing required environment variable: ${var}" >&2
    missing=1
  fi
done
if [[ "${missing}" -ne 0 ]]; then
  echo "Export DATABRICKS_HOST, DATABRICKS_TOKEN, GIT_FOLDER, and ALERT_EMAIL, then re-run." >&2
  exit 1
fi

# Raw substitution writes these values into JSON strings. A quote, backslash,
# or newline would produce JSON the API would reject.
for var in GIT_FOLDER ALERT_EMAIL; do
  case "${!var}" in
    *\"*|*\\*|*$'\n'*)
      echo "${var} contains a quote, backslash, or newline, which would break the job JSON." >&2
      exit 1
      ;;
  esac
done

if [[ "${GIT_FOLDER}" != /* ]]; then
  echo "GIT_FOLDER must be an absolute workspace path starting with /." >&2
  exit 1
fi

if ! command -v envsubst >/dev/null 2>&1; then
  echo "envsubst was not found. Install gettext, then re-run." >&2
  exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "python3 is required to read the Jobs API JSON." >&2
  exit 1
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"
template="${repo_root}/databricks/jobs/lakeview_daily.json"
if [[ ! -f "${template}" ]]; then
  echo "Job definition not found: ${template}" >&2
  exit 1
fi

host="${DATABRICKS_HOST%/}"
rendered="$(mktemp)"
reset_body="$(mktemp)"
trap 'rm -f "${rendered}" "${reset_body}"' EXIT

# The explicit list stops envsubst from replacing any other $name in the environment.
envsubst '${GIT_FOLDER} ${ALERT_EMAIL}' < "${template}" > "${rendered}"

if grep -F -q '${GIT_FOLDER}' "${rendered}" || grep -F -q '${ALERT_EMAIL}' "${rendered}"; then
  echo "The rendered job definition still contains a placeholder. Refusing to deploy." >&2
  exit 1
fi

if ! python3 -c 'import json, sys; json.load(open(sys.argv[1], encoding="utf-8"))' "${rendered}"; then
  echo "Rendered job definition is not valid JSON." >&2
  exit 1
fi

# On an HTTP error, curl --fail-with-body still returns the response body.
# Print that body and stop. Do not print the request, which contains the token.
call_api() {
  local method="$1"
  local path="$2"
  local body_file="${3:-}"
  local response=""
  local curl_args=(
    --fail-with-body
    --silent
    --show-error
    --request "${method}"
    --header "Authorization: Bearer ${DATABRICKS_TOKEN}"
    --header "Accept: application/json"
  )
  if [[ -n "${body_file}" ]]; then
    curl_args+=(--header "Content-Type: application/json" --data-binary @"${body_file}")
  fi
  if ! response="$(curl "${curl_args[@]}" "${host}${path}")"; then
    printf '%s\n' "${response}" >&2
    exit 1
  fi
  printf '%s' "${response}"
}

# The name filter is case insensitive, so the loop still checks the exact name.
# An empty workspace returns {} with no jobs key.
job_id=""
page_token=""
while true; do
  list_path="/api/2.2/jobs/list?name=lakeview_daily&limit=100"
  if [[ -n "${page_token}" ]]; then
    encoded_token="$(python3 -c 'import urllib.parse, sys; print(urllib.parse.quote(sys.argv[1], safe=""))' "${page_token}")"
    list_path="${list_path}&page_token=${encoded_token}"
  fi
  list_json="$(call_api GET "${list_path}")"
  found_id="$(printf '%s' "${list_json}" | python3 -c '
import json
import sys

data = json.load(sys.stdin)
for job in data.get("jobs") or []:
    settings = job.get("settings") or {}
    if settings.get("name") == "lakeview_daily":
        print(job["job_id"])
        break
')"
  if [[ -n "${found_id}" ]]; then
    job_id="${found_id}"
    break
  fi
  next_token="$(printf '%s' "${list_json}" | python3 -c '
import json
import sys

data = json.load(sys.stdin)
print(data.get("next_page_token") or "")
')"
  if [[ -z "${next_token}" || "${next_token}" == "${page_token}" ]]; then
    break
  fi
  page_token="${next_token}"
done

if [[ -n "${job_id}" ]]; then
  python3 -c '
import json
import sys

settings = json.load(open(sys.argv[1], encoding="utf-8"))
payload = {"job_id": int(sys.argv[2]), "new_settings": settings}
with open(sys.argv[3], "w", encoding="utf-8") as handle:
    json.dump(payload, handle)
' "${rendered}" "${job_id}" "${reset_body}"
  call_api POST "/api/2.2/jobs/reset" "${reset_body}" >/dev/null
else
  created="$(call_api POST "/api/2.2/jobs/create" "${rendered}")"
  job_id="$(printf '%s' "${created}" | python3 -c 'import json, sys; print(json.load(sys.stdin)["job_id"])')"
fi

printf '%s\n' "${job_id}"
