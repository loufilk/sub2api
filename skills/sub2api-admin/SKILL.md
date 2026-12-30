---
name: sub2api-admin
description: Manage Sub2API accounts, groups, proxies, redeem codes, TLS profiles and error rules via the admin CLI.
---

# Sub2API Admin

From this skill directory use `node scripts/sub2api-admin.js accounts list --page-size 20`. Reuse `SUB2API_BASE_URL` and `SUB2API_ADMIN_API_KEY` or `SUB2API_JWT`. The key takes precedence.
For other commands search [the CLI reference](references/admin-cli.md) by resource. Check IDs and names before bulk changes, then verify with a targeted read. Reuse the same idempotency key for the same redemption.
Export only with `--file` to a new private file (0600) outside the worktree. Remove temporary exports after use.
