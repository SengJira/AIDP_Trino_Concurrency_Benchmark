#!/usr/bin/env bash
# Fails if any credential value from the environment appears in tracked or staged files.
set -u
cd "$(git rev-parse --show-toplevel)"
fail=0
for v in AIDP_S3_ACCESS_KEY AIDP_S3_SECRET_KEY DDAE_PASSWORD DPE_PASSWORD DSE_API_KEY; do
  val="${!v:-}"
  if [[ -z "$val" ]]; then echo "check_secrets: $v not set, cannot check"; fail=1; continue; fi
  if git grep -q -F -e "$val" -- . || git grep --cached -q -F -e "$val" -- .; then
    echo "check_secrets: value of $v found in repo:"; git grep -l -F -e "$val" -- .; fail=1
  fi
done
(( fail == 0 )) && echo "check_secrets: OK"
exit $fail
