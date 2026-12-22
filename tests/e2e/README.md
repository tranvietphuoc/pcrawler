# End-to-end tests

Run against the live Docker cluster. Both suites need a deterministic test site
inside the compose network and private-address fetching enabled **for the test only**.

```bash
# 1. cluster with private URLs allowed (test site lives on the docker network)
FLOW_ALLOW_PRIVATE_URLS=true docker compose up -d --build

# 2. test site (alias `testsite`, reachable only from inside the network)
docker run -d --rm --name pc-testsite --network pcrawler_pcrawler-network \
  --network-alias testsite -v "$PWD/tests/e2e:/e2e:ro,z" pcrawler-api python /e2e/testsite.py

# 3. backend: every node type through API → Redis → worker → DB, webhooks, exports
E2E=1 uv run pytest tests/e2e/test_backend_e2e.py -v

# 4. UI: Playwright journeys on http://localhost:8080 (E2E_HEADED=1 to watch)
uv run pytest tests/e2e/test_ui.py -v

# 5. restore safe settings
docker stop pc-testsite
docker compose up -d --no-deps api worker scheduler   # FLOW_ALLOW_PRIVATE_URLS back to false
```

Tests create flows prefixed `E2E` and delete them; data tables named `e2e_*` are kept.
Set `PCRAWLER_API_KEY` in the environment if the API requires a key.
