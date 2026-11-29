# kafscale.io markdown Worker

GitHub Pages cannot honor `Accept: text/markdown`. Cloudflare's Markdown for Agents feature needs a Pro plan or higher, and this zone is on the Free plan. This Worker is the Free-plan stand-in.

It is excluded from the GitHub Pages build. Do not put it on a public Pages path.

## What it does

- Route: `kafscale.io/*`
- If `Accept` includes `text/markdown`, it fetches the matching markdown copy from the origin (`/index.md` for the homepage, `/path/index.md` for every other page) and returns it with `Content-Type: text/markdown; charset=utf-8` and `Vary: Accept`.
- If that `.md` file is missing, it passes the original request through (usually the HTML page).
- All other requests are passed through. Direct `.md` URLs keep their body and are labeled as markdown.

## Deploy in the Cloudflare dashboard

1. Log in to the [Cloudflare dashboard](https://dash.cloudflare.com/) and select the account that owns the kafscale.io zone.
2. Go to **Workers & Pages** and select **Create**.
3. Choose **Start with Hello World!** (or any blank Worker) and name it `kafscale-markdown`. Create and deploy it once so the Worker exists.
4. Open the Worker, select **Edit code**, replace the file with `worker.js` from this folder (the ES module that starts with `export default`), then **Deploy**.
5. In the Worker, go to **Settings**, then **Domains & Routes**, then **Add route**:
   - Route: `kafscale.io/*`
   - Zone: `kafscale.io`
6. Leave `www.kafscale.io` alone. It already 301s to the apex, and the apex Worker will handle the follow-up request.

## Check it

After GitHub Pages has published the `.md` copies and the route is attached:

```
curl -sS -D - -o /tmp/kafscale.md -H 'Accept: text/markdown' https://kafscale.io/
```

Expect `server: cloudflare`, a `cf-ray` header, `content-type: text/markdown; charset=utf-8`, `vary` including `Accept`, and a markdown body that starts with `# KafScale`.

```
curl -sS -D - -o /dev/null https://kafscale.io/
```

Expect the usual HTML homepage (`content-type: text/html`).

The Worker stays on the Free plan. A `kafscale.io/*` route runs on every request to the apex, including assets, and those requests count toward the [Workers Free limit](https://developers.cloudflare.com/workers/platform/pricing/) (100,000 requests per day on Free).

## Managed robots.txt

This Worker does not change `robots.txt`. The origin file in the site root is the one we want served. If Cloudflare Bot Preference Sync is on and Training is set to Disallow, Cloudflare prepends a managed block with `ai-train=no` and `Disallow` rules for training crawlers, which conflicts with that file. See the deploy notes in `bots/oss-growth/` in the team repo.
