#!/bin/sh
set -eu

# Run on the operator's machine. Keep the plaintext out of arguments and files.
base64url() {
  openssl base64 -A | tr '/+' '_-' | tr -d '='
}
random=$(openssl rand -base64 32)
[ "${#random}" = 44 ] || exit 1
key="local_$(printf %s "$random" | tr '/+' '_-' | tr -d '=')"
hash=$(printf %s "$key" | openssl dgst -sha256 -binary | base64url)
[ "${#hash}" = 43 ] || exit 1
printf 'Private access key (give to user once): %s\nHash (add to LOCAL_KEY_HASHES): %s\n' "$key" "$hash"
