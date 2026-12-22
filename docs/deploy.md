# Deploying Relay and AlgoAlarm

Both run on one Linux server with Docker. The bot is the only public part; Relay, Postgres
and Kafka have no public ports.

```
Telegram ──HTTPS──> Caddy ──> AlgoAlarm ──> Relay API ──> Postgres, Redpanda
    ^                                                          │
    └───────────────────── delivery worker <───────────────────┘
```

## 1. Server

- Ubuntu, 4 GB of memory or more. ARM works.
- Open ports 80 and 443 in the cloud provider's firewall. Allow SSH (22) with keys only.
- On Oracle, also allow 80 and 443 in the server's own firewall:

  ```bash
  sudo iptables -I INPUT -p tcp -m multiport --dports 80,443 -j ACCEPT
  sudo netfilter-persistent save
  ```

- Install [Docker Engine](https://docs.docker.com/engine/install/ubuntu/) with the Compose
  plugin.
- Point a domain (or a free DuckDNS name) at the server's IP address.

## 2. Start Relay

```bash
git clone https://github.com/praveen-p09/relay.git
git clone https://github.com/praveen-p09/cp-reminder-bot.git
cd relay/deploy
bash deploy.sh relay     # creates .env
nano .env                # fill in the empty values
bash deploy.sh relay     # starts Relay and creates the bot's API key
```

This does not message anyone. Check it with `docker compose ps`.

## 3. Switch the bot over

1. **Suspend the bot on Render first.** Two running copies would both send reminders.
2. Run `bash deploy.sh bot`. It points Telegram's webhook at this server.
3. Send `/start` to the bot, then watch `docker compose logs -f bot delivery`.

**To go back:** run `docker compose stop bot`, then resume the bot on Render with
`SET_WEBHOOK=true`.

## Everyday tasks

| Task | Command (in `relay/deploy`) |
| --- | --- |
| Update | `git pull`, also in `cp-reminder-bot`, then `bash deploy.sh bot` |
| Logs | `docker compose logs -f delivery` |
| Status counts | `docker compose exec postgres psql -U relay -c "SELECT status, count(*) FROM notifications GROUP BY 1"` |

## Backups

A dump is written to `deploy/backups` every day and kept for 7 days. These are on the same
server, so copy them somewhere else regularly, for example from your own computer:

```bash
scp "user@server:relay/deploy/backups/*.dump" ./relay-backups/
```

To restore one, which **replaces the current data**:

```bash
docker compose stop api publisher dispatcher delivery bot
docker compose exec -T postgres pg_restore -U relay -d relay --clean --if-exists < backups/FILE.dump
bash deploy.sh bot
```

Subscribers and timezones are in Supabase, not in these backups.
