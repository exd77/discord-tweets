# discord-tweets

A Discord bot that monitors Twitter/X accounts and forwards new tweets into Discord channels as rich embeds. Built on `discord.py` + `twikit`, with multi-account cookie rotation so a single bot instance can ride out rate limits and dead tokens.

## Features

- Per-channel watchlist — every Discord channel manages its own list of monitored Twitter accounts.
- Auto-detect tweet type — original, reply, retweet, quote — and tag each embed accordingly.
- Multi-token rotation — up to 7 Twitter cookie pairs (`AUTH_TOKEN` + `CT0`); the bot rotates on rate limit, marks dead tokens as invalid, and recovers automatically.
- Human-pacing — randomized check intervals per account so the traffic pattern doesn't look like a scraper.
- Persistent state — tracks the last seen tweet ID per account so restarts don't replay history.
- Systemd service file included for production.

## Quickstart

```bash
# 1. Clone & enter
git clone https://github.com/exd77/discord-tweets.git
cd discord-tweets

# 2. Set up Python env
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# 3. Configure secrets
cp .env.example .env
nano .env   # fill in DISCORD_TOKEN + at least one AUTH_TOKEN/CT0 pair

# 4. Run
python bot.py
```

For production, drop `discord-tweets.service` into `/etc/systemd/system/` and:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now discord-tweets
journalctl -u discord-tweets -f
```

## Discord commands

| Command | What it does |
| --- | --- |
| `!tweets <username>` | Add a Twitter account to this channel's watchlist. |
| `!untweets <username>` | Remove a Twitter account from this channel's watchlist. |
| `!list` | Show all accounts being monitored in the current channel. |
| `!tweethelp` | Show the command reference. |

Usernames are accepted with or without `@`.

## Environment variables

Copy `.env.example` to `.env` and fill in:

```
DISCORD_TOKEN=        # Discord bot token from the Developer Portal
AUTH_TOKEN1=          # Twitter cookie auth_token (account #1)
CT0_1=                # Twitter cookie ct0 (account #1)
AUTH_TOKEN2..7=       # Optional additional cookie pairs for rotation
CT0_2..7=
```

You need at least `AUTH_TOKEN1` + `CT0_1`. Adding more pairs gives the bot fallbacks when one gets rate-limited or invalidated.

## How the bot works

The runtime is a single `bot.py` process with a few cooperating loops.

1. **Boot.** `discord.py` connects to the Discord gateway. State files (`tweets_last.json`, `tweets_monitored.json`) are loaded into memory if they exist; otherwise empty defaults are used.
2. **Twikit auth.** The bot reads cookie pairs from `.env`, picks the first usable token, and authenticates against Twitter using `twikit.Client.set_cookies()`. No password login, only cookie-based.
3. **Monitoring loop (background task).** Once the bot is `ready`, a long-running async loop walks every `(channel_id, username)` pair currently in the watchlist:
   - Skips accounts whose per-account check interval hasn't elapsed yet (human-pacing).
   - Calls `client.get_user_by_screen_name()` (cached) and `user.get_tweets("Tweets")` to fetch the latest tweets.
   - Compares each tweet ID against the last-seen ID stored in `tweets_last.json`. New tweets get pushed to Discord.
4. **Tweet classification.** Before sending, each tweet is classified as `original` / `reply` / `retweet` / `quote`. The embed adopts a different emoji + color per type and includes the original author's avatar, content, media, and a Twitter link.
5. **Token rotation.** Twikit errors are scanned for known rate-limit / invalid-token signatures:
   - Rate-limited → mark the token as cooling down, switch to the next available token, retry.
   - Invalid (logged out, suspended, expired) → mark the token dead and never use it again until restart.
   - Periodic proactive rotation prevents any single token from carrying all traffic.
6. **State persistence.** After every successful notify, `tweets_last.json` is rewritten so the same tweet doesn't re-fire on restart. Watchlist mutations from `!tweets` / `!untweets` flush `tweets_monitored.json` immediately.
7. **Logging.** Standard logs go to stdout (captured by systemd / `tweets-bot.log`); errors go to `tweets-bot-error.log`. The bot also prints a token-health summary every monitoring cycle.

## File layout

```
discord-tweets/
├─ bot.py                    # main bot + monitoring loop + commands
├─ requirements.txt          # discord.py, twikit, python-dotenv, httpx, aiohttp
├─ discord-tweets.service    # systemd unit for production
├─ .env.example              # env var template (no real secrets)
├─ .gitignore                # excludes .env, logs, venv, state JSON
└─ README.md
```

Files generated at runtime (excluded by `.gitignore`):

- `.env` — real Discord token + Twitter cookies
- `tweets_last.json` — last seen tweet ID per `(channel, username)`
- `tweets_monitored.json` — channel → watchlist mapping
- `tweets-bot.log`, `tweets-bot-error.log` — runtime logs
- `venv/`, `__pycache__/`

## Notes

- The bot stores its state in flat JSON files, not a database. Easy to inspect, easy to back up, but not built for huge fleets — single-host deployment is the assumption.
- Twikit can break when X changes their API. If you see crashes around `legacy['followers_count']` or transaction signing, check [twikit-hotfix](https://github.com/exd77/twikit-hotfix) for the patch script.
- Cookies expire. When all 7 tokens are marked dead, the bot stops checking accounts. Refresh cookies in `.env` and restart.
