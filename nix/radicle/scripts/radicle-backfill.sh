# Fetch every repository the routing table knows of that is not stored yet.
db=$RAD_HOME/node/node.db
storage=$RAD_HOME/storage
work=${BACKFILL_WORK_DIR:?}

# A fetch that timed out leaves <rid>.tmp behind and blocks that repo for good.
find "$storage" -mindepth 1 -maxdepth 1 -type d -name '*.tmp' -mmin +60 -print -exec rm -rf -- {} + |
  sed 's/^/removed stale .tmp: /'

stored() {
  find "$storage" -mindepth 1 -maxdepth 1 ! -name '*.tmp' -printf '%f\n'
}

sqlite3 -readonly "$db" "select distinct repo from routing" | sed 's/^rad://' | sort >"$work/all"
stored | sort >"$work/have"
# Repositories blocked by policy are never fetched.
sqlite3 -readonly "$RAD_HOME/node/policies.db" "select id from seeding where policy = 'block'" |
  sed 's/^rad://' | sort >"$work/blocked"
sort -m "$work/have" "$work/blocked" >"$work/skip"
comm -23 "$work/all" "$work/skip" | shuf >"$work/todo"
echo "known $(wc -l <"$work/all"), stored $(wc -l <"$work/have"), to fetch $(wc -l <"$work/todo")"

xargs -a "$work/todo" -P "${BACKFILL_JOBS:-6}" -I{} \
  timeout 150 rad sync --fetch --replicas 1 --timeout 120s rad:{} >/dev/null 2>&1
echo "stored after: $(stored | wc -l)"
