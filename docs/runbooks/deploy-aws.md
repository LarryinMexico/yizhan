# Deploying to AWS (one EC2 instance)

Executed by the owner in the AWS console. **Nothing here has been run yet.** Every step
that creates a resource costs money or credits: read "Cost" first and decide before
continuing.

Before you start, `src/yizhan/delivery/worker.py` and `backoff.py` must be written. The
production stack runs the worker, and without it nothing is delivered.

## Cost

Checked on 2026-12-28.

| Item | Price | Source | Confidence |
|---|---|---|---|
| Public IPv4 address (in use or idle) | $0.005/hour, about $3.65/month | [VPC pricing](https://aws.amazon.com/vpc/pricing/) | official page |
| `t4g.small` (2 GB), us-east-1, on demand | $0.0168/hour, about $12.26/month | [AWS price data](https://b0.p.awsstatic.com/pricing/2.0/meteredUnitMaps/ec2/USD/current/ec2-ondemand-without-sec-sel/US%20East%20(N.%20Virginia)/Linux/index.json) | AWS data file behind the pricing page |
| `t4g.medium` (4 GB), same | $0.0336/hour, about $24.53/month | same file | same |
| 30 GB gp3 volume, us-east-1 | $0.08/GB-month, about $2.40/month | [AWS price data](https://b0.p.awsstatic.com/pricing/2.0/meteredUnitMaps/ec2/USD/current/ebs.json) | same |

Prices differ by region; recheck on the [EC2](https://aws.amazon.com/ec2/pricing/on-demand/) and
[EBS](https://aws.amazon.com/ebs/pricing/) pricing pages on the day you launch.

That is about **$18/month** on `t4g.small`, or $31 on `t4g.medium`, plus data transfer and,
for `t4g`, extra CPU credits if the CPU stays busy (instances start in Unlimited mode).

Two offers can change this. Check which applies to your account:

- **Free plan** (new accounts): $100 in credits, up to $100 more for activities. It ends
  after 6 months or when the credits run out, whichever is first; then the account is
  suspended and its resources are inaccessible until you upgrade (data is kept 90 days).
  Sources: [Free Tier](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/free-tier.html),
  [FAQ](https://aws.amazon.com/free/faqs/). `t4g.small` is listed as
  [eligible](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-free-tier-usage.html);
  `t4g.medium` is not listed.
- **T4g trial:** the [T4g page](https://aws.amazon.com/ec2/instance-types/t4/) offers
  `t4g.small` free for 750 hours a month until 2027-12-31. It does not say whether accounts
  on the Free plan get it.

**Your decision, recorded here before step 2:**

- Account plan (Free / Paid): …
- Credit balance and expiry date (Billing → Credits): …
- Instance type and monthly price you approve: …

## 1. Budget first

Billing → Budgets → monthly cost budget, email alerts at $10 and $25 of actual cost.
A budget only sends email; it does not stop anything.

## 2. Instance

- Ubuntu Server 24.04 LTS, **64-bit ARM**, `t4g.small`.
- 30 GB gp3 root volume.
- A new key pair. Keep the private key on your machine only.

With the limits in `compose.prod.yaml`, the stack used about 0.7 GB idle and under load on
a laptop (2000 messages, 2026-12-28), so 2 GB should be enough with swap. Move to a larger
type only if the measurements in step 9 say so.

## 3. Network

- Allocate an Elastic IP and associate it with the instance.
- Security group inbound: 80 and 443 from anywhere; 22 from anywhere. SSH accepts keys
  only (Ubuntu's cloud images disable password login; check with
  `sudo sshd -T | grep passwordauthentication`). GitHub Actions connects from changing
  addresses, which is why 22 is not limited to yours.

## 4. Prepare the server

Install Docker Engine and the Compose plugin from Docker's repository, following
[the official instructions](https://docs.docker.com/engine/install/ubuntu/). Then:

```bash
# 2 GB of swap, so a memory spike slows the machine down instead of killing Kafka
sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile
sudo mkswap /swapfile && sudo swapon /swapfile
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab

sudo apt install -y unattended-upgrades
sudo dpkg-reconfigure -plow unattended-upgrades

# a user that deploys
sudo adduser --disabled-password --gecos "" deploy
sudo usermod -aG docker deploy
sudo install -d -o deploy -g deploy /opt/yizhan
```

Membership of the `docker` group is equivalent to root on this machine, so guard the
deploy key accordingly.

## 5. Host name

Either point an A record of a domain you own at the Elastic IP, or use
`<ip-with-dashes>.sslip.io` (for `203.0.113.5`: `203-0-113-5.sslip.io`) until you buy one.
If certificate issuance for the free name is rate limited, use your own domain.

## 6. Configuration on the server

As `deploy`:

```bash
git clone https://github.com/LarryinMexico/yizhan.git /opt/yizhan
cd /opt/yizhan
cp .env.example .env && chmod 600 .env
openssl rand -hex 24        # use as the database password
nano .env
```

In `.env` set `SITE_HOST`, `POSTGRES_PASSWORD`, `ALLOW_INSECURE_ENDPOINTS=false` and keep
`RATE_LIMIT_SIGNUPS_PER_HOUR=5`. Never commit or print this file. The database password
takes effect only when the database volume is first created.

## 7. Start

```bash
docker compose -f compose.yaml -f compose.prod.yaml up -d --build --wait
```

## 8. Backups

```bash
sudo install -d -o deploy -g deploy -m 700 /var/backups/yizhan
crontab -e    # as deploy
```

```cron
15 3 * * * cd /opt/yizhan && docker compose -f compose.yaml -f compose.prod.yaml exec -T postgres pg_dump -U yizhan -d yizhan | gzip > /var/backups/yizhan/$(date +\%F).sql.gz
30 3 * * * find /var/backups/yizhan -name '*.sql.gz' -mtime +7 -delete
```

Restore once into a scratch database to prove the dumps work. They are on the same disk as
the database, so they protect against mistakes, not against losing the instance.

## 9. Verify

- `scripts/smoke.sh https://<host> https://webhook.site/<id>` prints `SMOKE OK`, and
  webhook.site shows the request with `Yizhan-Signature`. Anything sent there is visible to
  anyone with the URL; the smoke test sends no real data.
- `sudo reboot`, wait 3 minutes, run the smoke test again.
- `free -m` shows headroom. Record it here: …

## 10. Automatic deploys (optional)

On GitHub, add under Settings → Secrets and variables → Actions:

| Kind | Name | Value |
|---|---|---|
| secret | `DEPLOY_HOST` | the host name or IP |
| secret | `DEPLOY_USER` | `deploy` |
| secret | `DEPLOY_SSH_KEY` | private key of a new key pair made only for deploys |
| secret | `DEPLOY_KNOWN_HOSTS` | the server's host key line, see below |
| variable | `PUBLIC_URL` | `https://<host>` |
| variable | `SMOKE_RECEIVER_URL` | a `https://webhook.site/<id>` URL |

Put the deploy public key in `/home/deploy/.ssh/authorized_keys`. Get the host key line on
the server itself (`cat /etc/ssh/ssh_host_ed25519_key.pub`, prefixed with the host name),
not with `ssh-keyscan` over the network. Then run the **Deploy** workflow from the Actions
tab, or push a `v*` tag.

## Tearing down

Terminate the instance **and** release the Elastic IP (an idle address is still billed),
then check that no volume or snapshot remains.
