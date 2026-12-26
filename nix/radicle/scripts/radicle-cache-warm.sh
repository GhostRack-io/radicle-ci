# Keep the explorer's heaviest API answers in the nginx cache.
api=http://127.0.0.1/api/v1
host=${RADICLE_WEB_HOST:?}

get() {
  curl -s -o /dev/null -m 120 -H "Host: $host" "$api$1"
}

for p in /node /stats /info "/repos?show=pinned&perPage=1&page=0"; do
  get "$p"
done
for s in activity seeding; do
  for page in 0 1 2; do
    q="/repos?show=all&perPage=24&page=$page&sort=$s"
    get "$q"
    curl -s -m 120 -H "Host: $host" "$api$q" | jq -r '.[].rid'
  done
done | sort -u | while read -r rid; do
  get "/repos/$rid"
done
