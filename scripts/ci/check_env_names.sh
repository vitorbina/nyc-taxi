#!/usr/bin/env bash
# CI check: deploy/production.enc.env has exactly the variables of .env.example.
# SOPS encrypts only the values, the names stay plain text, so this needs no key
# and runs on pull requests too. It catches a variable added to the example (and to
# docker-compose.yml) but forgotten in production, before the deploy does.
set -euo pipefail

cd "$(dirname "$0")/../.."
# Uppercase NAME= lines only: skips comments and SOPS's own sops_* metadata
names() { grep -oE '^[A-Z][A-Z0-9_]*=' "$1" | tr -d '=' | sort -u; }

missing=$(comm -23 <(names .env.example) <(names deploy/production.enc.env))
extra=$(comm -13 <(names .env.example) <(names deploy/production.enc.env))

for name in $missing; do
    echo "::error file=deploy/production.enc.env::$name is in .env.example but not in production (sops edit deploy/production.enc.env)"
done
for name in $extra; do
    echo "::error file=.env.example::$name is in production but not in .env.example"
done
[ -z "$missing$extra" ] || exit 1
echo "production env: same $(names .env.example | wc -l) variables as .env.example"
