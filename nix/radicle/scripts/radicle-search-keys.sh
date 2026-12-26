# Create, or read back, the Meilisearch keys of radicle-httpd (search only)
# and radicle-search (writes the index), and write them to env files for
# their units. A key's value follows from the master key and its fixed uid,
# so it stays the same across restarts.
url=http://127.0.0.1:7700
index=repos
out=${KEYS_DIR:?}
search_uid=adc2ff6c-7525-4f63-91e5-ea0abd27db38
write_uid=c0852a04-73ae-49c7-8a2c-c84cfbfde492

master=$(<"${CREDENTIALS_DIRECTORY:?}/meili-master")
master=${master//\\/\\\\}
master=${master//\"/\\\"}

# The master key goes to curl on stdin, never on its command line.
meili() {
  printf 'header = "Authorization: Bearer %s"\n' "$master" |
    curl -sS -m 10 -K - -H 'Content-Type: application/json' "$@"
}

ready=
for _ in $(seq 60); do
  if curl -sf -m 2 -o /dev/null "$url/health"; then
    ready=1
    break
  fi
  sleep 1
done
if [[ -z $ready ]]; then
  echo "Meilisearch is not healthy after 60 s" >&2
  exit 1
fi

# A key is created only when Meilisearch says it does not exist. Any other
# answer is retried a few times, as Meilisearch can be slow while it indexes.
key() {
  local uid=$1 description=$2 actions=$3 response status body
  for _ in 1 2 3 4 5; do
    response=$(meili -w '\n%{http_code}' "$url/keys/$uid") || response=$'\n000'
    status=${response##*$'\n'}
    body=${response%$'\n'*}
    case $status in
      200)
        jq -er .key <<<"$body"
        return
        ;;
      404)
        body=$(jq -n --arg uid "$uid" --arg description "$description" --arg index "$index" \
          --argjson actions "$actions" \
          '{uid: $uid, description: $description, actions: $actions, indexes: [$index], expiresAt: null}')
        meili --fail -X POST --data-binary "$body" "$url/keys" | jq -er .key
        return
        ;;
    esac
    echo "reading key $uid: HTTP $status, retrying" >&2
    sleep 3
  done
  echo "reading key $uid failed" >&2
  return 1
}

search_key=$(key "$search_uid" "radicle-httpd" '["search"]')
write_key=$(key "$write_uid" "radicle-search" '["*"]')

umask 077
printf 'RADICLE_SEARCH_URL=%s\nRADICLE_SEARCH_KEY=%s\nRADICLE_SEARCH_TIMEOUT_MS=3000\n' \
  "$url" "$search_key" >"$out/httpd.env"
printf 'RADICLE_SEARCH_MEILI_URL=%s\nRADICLE_SEARCH_MEILI_KEY=%s\n' \
  "$url" "$write_key" >"$out/search.env"
