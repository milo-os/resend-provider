# Lifecycle intake

`lifecycle-intake` receives calls from RudderStack's Webhook destination at
`POST /lifecycle/v1/rudderstack`, authenticates and counts them, and turns
mapped track calls into Resend events. In dry run, the default, it only logs
what it would send and needs neither NATS, Milo nor a Resend key. With a
[recipient limit](#limiting-who-is-emailed) on, dry run needs Milo.

| Answer | When |
|---|---|
| 200 | Calls handled: sent, already sent, [parked](#parking) until they can be sent, with no Resend output, made by a machine account, outside the recipient limit, or given up and counted as missed |
| 400 | Body isn't JSON, or a call has no `type` |
| 401 | No accepted bearer token |
| 404 / 405 | Another path, or a method other than POST |
| 413 | Body over 256 KiB, or more than 100 calls in one body |
| 415 | Content type isn't `application/json` |
| 422 | Resend refused an event for good; counted as a miss |
| 429 | Over 20 authenticated requests per second (burst 100), over the intake's share of Resend's limit, or a body that ran past 10 seconds before reaching some of its calls |
| 503 | Retry: no User has the call's user ID and it isn't a machine account's, there is no room to park the call, another worker holds the send, the ledger or Milo is unreachable, or Resend failed before taking the event |

A body is answered with the worst of its calls' answers, so one call to
retry makes RudderStack retry the body. Calls already sent are then skipped.

A body holds one call object or an array of up to 100. The intake serves
TLS only, unless started with `--insecure-http` for local use, and accepts
at most 256 connections at once.

## Logs

User IDs and message IDs are logged only as `userIdHash` and `messageIdHash`:
the first 12 hex characters of an HMAC-SHA256 keyed with
`LIFECYCLE_LOG_HMAC_KEY`. Traits, properties and context are never decoded,
and the `Authorization` header and the body are never logged. The logger also
redacts any email address. Rotating the log key only breaks correlation of
log lines across the change. `parkedIdHash` is the same kind of hash of the
event's ledger key: it links the line that ends a parked call to the line that
parked it.

## Metrics

| Metric | Labels |
|---|---|
| `resend_provider_lifecycle_requests_total` | `code` |
| `resend_provider_lifecycle_calls_total` | `type`, `result` (`mapped`, `ignored`, `anonymous`) |
| `resend_provider_lifecycle_events_total` | `event`, `dry_run` |
| `resend_provider_lifecycle_send_outcomes_total` | `event`, `outcome` (`recipient_not_allowed` for a person outside the recipient limit, `machine_account` for a call no person made, `parked_lookup_error` for a [parked](#parking) person who can't be looked up; `parked_expired`, `parked_not_approved`, `parked_unverified` and `parked_user_deleted` for a parked call that ends unsent) |
| `resend_provider_lifecycle_misses_total` | `reason` (`stale_claim`, `ambiguous`, `rejected`, `invalid`, `release_failed`, `gave_up`, `parked_expired`) |
| `resend_provider_lifecycle_gave_up_total` | `outcome` that kept failing |
| `resend_provider_lifecycle_retries_untracked_total` | |
| `resend_provider_lifecycle_mark_sent_failures_total` | |
| `resend_provider_lifecycle_catalog_drift_total` | |
| `resend_provider_lifecycle_parked` | |
| `resend_provider_lifecycle_parked_last_sweep_timestamp_seconds` | |

## Sending

Each mapped call becomes at most one Resend event:

| RudderStack track | Resend event | Payload | Sent once per |
|---|---|---|---|
| `Signed Up` | `user.signed_up` | | person |
| `Default Payment Method Saved`, `Invitation Accepted`, `Invoice Terms Applied` | `payment_step.done` | `via`: `card`, `invitation` or `invoice_terms` | person, whichever comes first |
| `datumctl Used`, `MCP Used` | `agent.connected` | `via` | person |
| `Domain Added`, `Proxy Added`, `Workload Deployed`, `Tunnel Added`, `DNS Zone Added`, `Network Load Balancer Added` | `resource.created` | `kind`: `domain`, `proxy`, `workload`, `tunnel`, `dns_zone` or `network_load_balancer` | person and kind |

`Contributor Added` is not sent: rudderstack-provider's rule for it sets no
`userId`, so the call names the account that added the member, and a
welcome would reach the wrong person. It can be mapped once that rule sets
`userId` to the member, `object.spec.userRef.name`.

`payment_step.done` means the person has no payment step left. Its three
calls name the person who made the request, so nobody can end someone else's
reminder. Some events also wait for another; see
[Order of events](#order-of-events).

Machine accounts, such as a CI pipeline that creates a resource, have no one to
email. Their `userId` is their ServiceAccount's UID, a UUID, where a person's is
their User's name, all digits. A call is ignored, and isn't a miss, only when
Milo says no User has its ID and the ID is a UUID, so a person's call is never
dropped. While Milo can't be read, it is handled like any other. A dry run
doesn't tell machine accounts apart.

The person is found through the Milo Contact for their own address. Any
Contact may name a User: Milo's admission only checks that the User exists,
whatever the namespace or caller. But Milo keeps Contact emails unique, and
keeps the Contact it links to a User, whether it created `user-<name>` or
claimed a newsletter Contact by address, at the User's current email. So the
intake reads the User named by `userId` (a live get, one per call), and uses
the one Contact that names that User and has exactly the User's current
email, and that Contact's Resend contact. A Contact naming the User with any
other address is ignored. A User without an email, no match or more
than one, and a Contact whose current spec the Contact controller hasn't
handled yet (during an email change its Resend contact can still be the old
address's) all count as no usable Contact yet, and the call is
[parked](#parking). A missing User is retried instead, unless it is a machine
account. Before sending,
the intake reads the Resend contact and checks that it holds the User's
current address: the Contact's condition alone can't show that, since the
contact webhook stamps it with the current generation when it confirms an
earlier update. The Contact cache can lag the API server by its watch delay;
since the User and the Resend contact are read live and must match, a
lagging cache can only cause a delay. The worst case is an address change
that completes between that read and the send, a window of the limiter wait
(up to `--resend-max-wait`, 5 seconds) and the send: that one event goes to
the person's previous address, or, if the move already deleted that Resend
contact, Resend refuses it and it is counted as rejected and lost.

The intake's check depends on the Contact controller moving the Resend
contact after an address change. The contact webhook can stamp the Update
condition with the new generation before the controller has reconciled it,
and the controller then never moves the Resend contact; the intake refuses
to send, so nothing goes to the old address, but every event for that person
is parked and then expires. This is existing webhook behaviour, to fix in
a follow-up.

The cache holds a hash of each Contact's address,
never the address. At startup the intake
creates any of these event definitions Resend lacks. It never changes or
deletes one, and counts any whose schema differs as drift.

The sent ledger lives in two NATS KV buckets. A send is claimed with an
atomic create before it happens and marked sent after. A missed email beats a
duplicate, so when the intake can't tell whether a send happened, it counts
it as sent and as a miss:

- a claim still pending after 5 minutes, left by a crash;
- a Resend 5xx answer or a timeout after the request left, unless
  `--retry-ambiguous-sends` is on and the event isn't `payment_step.done`;
- a claim a failed send couldn't release, which no retry can then send.

Answers that show nothing was sent are retried, by RudderStack or, for an event
[others follow](#order-of-events), by the sweep: Resend's 429, 409
`concurrent_idempotent_requests`, 401, 403, 408 and 425, and requests that
never reached Resend. Other 4xx answers are dropped and counted as rejected.
Alert on any increase in the misses, for example
`increase(resend_provider_lifecycle_misses_total{reason="gave_up"}[1h]) > 0`,
and on the intake being unavailable.

RudderStack's router drops a job answered with a 5xx once 180 minutes have
passed since its first attempt and it has had 3 attempts; it retries a 429
until the job's retention runs out (rudder-server `retryLimitReached`). So a
call that keeps getting a 5xx answer is given up `--give-up-after` (default
2 hours, at most 169 minutes, leaving room for RudderStack's 5 minute
backoff) after the intake's first retry answer for it: the intake answers
200, counts `misses{reason="gave_up"}` and `gave_up_total` by the failing
outcome, and records the message so later copies are skipped. Each lost
event is counted once, except an unclear sign-up (see
[Order of events](#order-of-events)), however many calls for it are given up; the later
ones are `gave_up_again`. A 429 is never given up, but starts the clock.

The clock starts at the intake's first retry answer, so a call RudderStack
received long ago, such as after a backlog, still gets its attempts. A claim
in flight is never given up; if it is never sent, it is counted once, as a
stale claim. With the ledger down, a call is aged from its `receivedAt`
instead, and a later copy could be counted again; a call with neither a
ledger record nor a `receivedAt` is retried as before and counted in
`retries_untracked_total`. So with the ledger down during a RudderStack
backlog, a call received more than `--give-up-after` ago gets a 200 and is
counted lost without ever being tried. Attempts that
don't reach the processor don't start the clock: those made while the
intake is down, answered by the request limiter's 429, or deferred by the
body budget. RudderStack keeps retrying the 429s, but a long outage can let
it drop a call before the intake gives up on it; the availability alert
covers that. Reverse ETL jobs default to a 1 minute
retry window in rudder-server, which the slice that adds them must handle.

Calls run on a context detached from the request, so a client hanging up
or the pod stopping doesn't cut a send short; shutdown waits up to 50
seconds for them. A body starts no new call after 10 seconds and defers the
rest with 429. The intake keeps reconnecting to NATS through an outage,
answering 503 and reporting not ready meanwhile, and exits if the NATS
connection or the Contact cache stops for good. At startup it refuses a
`lifecycle-sent` bucket with a TTL, a `lifecycle-parked` one with a TTL under 28
days or that it can't list or purge, and either if it is in memory, discards
old keys or can't be read from its leader.

Each send carries the ledger key as Resend's `Idempotency-Key`. Resend's
send-event docs say a repeat within 24 hours starts no new run; only staging
can show it does, and only then should `--retry-ambiguous-sends` be turned on.

Resend's automation docs say a globally unsubscribed contact never receives
automation emails, and a step whose topic the contact opted out of is
skipped. Whether an event for an unsubscribed contact still starts a run is
not documented; staging has to show it.

## Order of events

An automation that starts on one event and waits for a second can miss the
second if it comes too early, and then email someone who needs no reminder. So
an event is held until at least 5 minutes after the one it follows was sent:

| Event | Follows |
|---|---|
| `payment_step.done` | `user.signed_up` |
| `resource.created` | `payment_step.done` |

- **Where it waits:** in the [parked](#parking) bucket, so a restart doesn't
  lose it, and the sent ledger still allows each event once. The call is
  answered 200, and a sweep sends the event once its wait is over. Holding ends
  30 seconds after the 5 minutes, the longest a send takes after its claim.
- **No sign-up on record:** `payment_step.done` waits 3 hours after it was first
  parked, which is how long RudderStack retries a call, then is sent. This also
  applies to people who signed up before the intake existed. A sign-up that
  arrives later still is sent after it.
- **No `payment_step.done` on record:** `resource.created` is sent at once.
- **When the first event fails:** `user.signed_up` and `payment_step.done` are
  parked, not left to RudderStack, when Resend limits or never gets them or the
  person can't be looked up. Otherwise nothing would show that they are on their
  way. The sweep retries them. A call that never got that far, because NATS was
  down, no User has its ID, or a request limit or the body's time ran out, isn't
  on record, and the events above don't wait for it.
- **When the order can't be read,** nothing is sent: a live call gets 503, and
  a parked one stays.
- **Unclear sends:** an unclear `payment_step.done` always counts as sent and as
  a miss. So does an unclear `user.signed_up`, unless
  `--retry-ambiguous-sends` is on and the sweep didn't send it. Then:
  - RudderStack retries it under the same `Idempotency-Key`, until the intake
    gives it up after `--give-up-after`. The ledger keeps it on record, so
    `payment_step.done` waits until 5 minutes after a retry is sent.
  - Nothing sends it later than 3 hours after the first unclear send. If it
    still isn't settled then, `payment_step.done` goes 5 minutes later, and a
    later sign-up call counts as a `stale_claim` miss, even if the sign-up was
    already given up.
  - After the flag is turned off, one that is already unclear can still be
    sent again in those 3 hours.
  - An image from before this change doesn't wait for one. With the flag on,
    don't roll back and forward again within 3 hours, or `payment_step.done`
    can go first.
- **Expiry:** an event held for a person who can be emailed doesn't expire while
  it waits.

An automation must make the wait its first step after the starting event.

The order is read from the leader of each bucket's stream. Any replica may
answer an ordinary KV read, and one that lags would hide an event just parked.

## Parking

Milo creates a Contact only once a User is approved and, after Milo v0.44.1,
has a verified email address. But `Signed Up` arrives at sign-up. So a call for a User without a usable Contact is parked: stored in
the `lifecycle-parked` bucket and answered 200. Every minute the intake looks
for parked people who now have one, and sends through the same checks as a
live call, including the recipient limit and the sent ledger. Events waiting
for [another event](#order-of-events) are parked the same way.

- **What is stored:** under a hash of the person, event and dedup key, the user
  ID, the RudderStack track name, and when the call was first parked. No
  message ID or address. Repeated calls for an event share one entry.
- **14 days:** a call still parked then is dropped. Nothing expires in the first
  5 minutes after a start, so Prometheus sees the count rise. The bucket's 30 day
  TTL is only a backstop for an intake that no longer sweeps; see
  [Turning it off](#turning-it-off). What NATS drops that way isn't counted.
- **Unsent endings:** only a loss counts as a miss and fires the misses alert.
  Each is a `send_outcomes_total` outcome:

  | Outcome | When | Miss |
  |---|---|---|
  | `parked_user_deleted` | The User was deleted. Dropped once a sweep sees it | No |
  | `parked_not_approved` | 14 days passed, and Milo shows the person was never approved: Pending or Rejected | No |
  | `parked_unverified` | 14 days passed, and the person was approved but has no Contact for their address because Milo shows it as unverified | No |
  | `parked_expired` | 14 days passed, and the person was approved or suspended without that reason, or has a Contact, or their state couldn't be read | Yes |

- **Rejected people** wait the 14 days, since Milo lets a rejected person be
  approved later.
- **Deleted Users** are looked for among up to 100 parked calls a sweep, chosen
  at random, so with more parked it can take longer than a minute.
- **Unverified people** wait the 14 days too, since verifying gives them a
  Contact. Milo must show both `emailVerification` as `Unverified` and the reason
  `AwaitingEmailVerification` on the User's `ContactSynced` condition. Milo
  v0.44.1 and older give approved people a Contact without that check and never
  set the reason, so there an approved person still counts as lost, as does one
  whose verification state is empty. Newer ones also set it for an unverified
  person who already has a Contact. That person can be sent to, so if a Contact
  names them with their current address, or the Contacts can't be read, the call
  counts as lost.
- **How that is read:** live from Milo, except the Contacts, which come from the
  same cache as for a send. A failed read never counts as deleted, not approved
  or unverified. The state comes from the User's PlatformAccess, because the
  User's own status can lag. Someone approved and
  later rejected counts as a loss if Milo's approval email was due to them. It
  isn't when their address was never verified.
- **Unclear sends:** a parked send that may or may not have happened counts as
  sent and as a miss, even with `--retry-ambiguous-sends` on, since Resend
  keeps an `Idempotency-Key` for only 24 hours.
- **Limits:** about 10,000 entries, checked before each write, and the
  bucket's 16 MiB, which NATS enforces. When either is reached, new calls get
  503. RudderStack retries them, and one that never fits is given up and
  counted as `gave_up_total{outcome="park_full"}`.
- **A User that doesn't exist** and isn't a machine account is never parked, so
  made-up user IDs can't fill the bucket. The call gets 503 and is given up as
  `gave_up_total{outcome="no_user"}`. While Milo can't be read, a sign-up or
  `payment_step.done` is parked unchecked, and dropped as `parked_user_deleted`
  if Milo then shows no such User, as for a machine account.

Besides the misses, alert on:

- `resend_provider_lifecycle_parked > 8000`;
- `time() - resend_provider_lifecycle_parked_last_sweep_timestamp_seconds > 900`,
  only where `DRY_RUN` is `false`, since a dry run never sweeps and reports 0;
- the bucket's stream, `KV_lifecycle-parked`, passing 80% of its bytes;
- `increase(resend_provider_lifecycle_send_outcomes_total{outcome="parked_lookup_error"}[10m]) > 0`,
  summed, for 30 minutes: someone who is ready can't be looked up. It stays on
  until they are sent or their call expires.

The last sweep's time starts when the intake does and moves when a sweep works.
It stands still, because events may then be waiting unseen, when:

- NATS fails: the parked calls can't be listed, the ledger can't be used, or an
  entry can't be removed;
- the live read of Milo fails. Each sweep with parked calls lists one Contact
  live, since the cache hides a failing Milo;
- no attempt succeeded, and Resend refused or limited a send, or two or more
  people couldn't be looked up.

One person whose User or Resend contact can't be read doesn't hold it back,
even when nobody else is waiting. They count as `parked_lookup_error` in every
sweep instead, which also shows an outage of Resend while only one person
waits. Two or more such people do hold it back whenever nobody else is sent, so
its alert can then stay on until they are sent or expire.

A restored `lifecycle-sent` has no record of events sent since the backup, so
any of them that is parked is sent again. Restoring `lifecycle-parked` from the
same backup doesn't help: it parks them again. Whenever you restore
`lifecycle-sent`:

1. Set `replicas` to 0 in the manifests the intake is deployed from, and wait
   until no pod is left. Flux undoes a `kubectl scale`, which could start the
   intake before the purge. Don't use a dry run, which answers 200 and drops
   every call. RudderStack retries a call for 3 hours, so finish within that.
2. Purge the parked calls before it starts again, whether or not you restored
   them too. [Turning it off](#turning-it-off) has the command.

The purge loses every event that was waiting, uncounted. It doesn't cover new
calls: someone who repeats something they first did after the backup can still
get that event twice.

## Limiting who is emailed

`ALLOWED_RECIPIENT_DOMAINS` limits whose events are sent. It is a comma
separated list of domains, such as `example.com,example.test`. It is an
environment variable only; there is no flag.

An event goes to whatever automations are enabled in that Resend team. The
intake can't choose or see which. The limit controls only whose events are
sent.

- **Unset** means no limit: events are sent for everyone.
- **Set but empty** is an error. The intake refuses to start.
- **Any bad entry** is an error too, such as an empty one, a trailing comma,
  `@example.com`, `*.example.com` or `localhost`. The error gives the entry's
  position, not its value.
- **The whole domain must match**, ignoring case. `example.com` doesn't allow
  `sub.example.com`; a subdomain needs its own entry.

The intake compares the User's current email, from the same live read it uses
to find the Contact. It does so before it looks for a Contact or calls
Resend. A person outside the list is skipped: the intake answers 200, logs
one line without the address or domain, and counts the outcome
`recipient_not_allowed`.

A skip isn't a miss, so it fires no alert. It isn't recorded in the ledger
either, so if the list is widened, later events for that person are sent. A
skipped event itself is sent only if RudderStack delivers it again.

A User that is missing or can't be read is still retried, unless it is a
machine account, and can be given up as a miss, because their domain is
unknown. One with no email is parked.

The limit is checked again when a parked call is sent. A person who leaves the
allowed domains before having a Contact is skipped only once they have one;
otherwise their call expires and counts as a miss.

In dry run with a limit, the intake reads each person's User from Milo and
logs whether it would send or skip. It still answers 200 and writes nothing.
If the User is missing, has no email or can't be read within 5 seconds, it
logs that it can't tell. If Milo is slow, a body of several calls can pass
its 10 second budget, and the calls left get a 429 as usual. This needs the
Milo mounts from step 10, the role from step 11 and egress to Milo from step
13, but no Resend key or NATS connection. The component in step 10 mounts the
NATS volumes too, so its NATS patches are still needed for the pod to start.
Without a Milo kubeconfig it can load, the intake refuses to start.

## Enabling it in an environment

The intake is the kustomize component `components/lifecycle-intake`. The
`default` build leaves it out, so no environment gets the Deployment or the
public route until it opts in. An environment must supply the following, then
add the component.

1. **Secret `lifecycle-intake`** in the target namespace, unprefixed. Keys:

   | Key | Value |
   |---|---|
   | `LIFECYCLE_INTAKE_TOKEN` | The bearer token RudderStack sends. At least 32 characters, generated, such as 32 random bytes in base64. |
   | `LIFECYCLE_INTAKE_TOKEN_PREVIOUS` | Optional. The token being rotated out. |
   | `LIFECYCLE_LOG_HMAC_KEY` | At least 32 random bytes. Separate from the tokens. |
   | `RESEND_API_KEY` | Only once `DRY_RUN` is `false`. A Resend key for the environment's team, ideally its own key rather than the manager's. |

   The intake refuses to start without a token or the log key, with a value
   holding whitespace or a control character (such as a trailing newline),
   with two equal tokens, or with a log key equal to a token.

2. **Serving certificate.** The pod refuses to start without one, so this
   patch must land with the enable switch. Add it to the Flux Kustomization's
   `spec.patches`, as is done for `resend-webhook`:

   ```yaml
   - patch: |-
       apiVersion: apps/v1
       kind: Deployment
       metadata:
         name: lifecycle-intake
       spec:
         template:
           spec:
             containers:
               - name: lifecycle-intake
                 volumeMounts:
                   - name: serving-certs
                     mountPath: /etc/lifecycle-intake/serving-certs
                     readOnly: true
             volumes:
               - name: serving-certs
                 csi:
                   driver: csi.cert-manager.io
                   readOnly: true
                   volumeAttributes:
                     csi.cert-manager.io/issuer-name: datum-control-plane
                     csi.cert-manager.io/issuer-kind: ClusterIssuer
                     csi.cert-manager.io/common-name: email-provider-resend-lifecycle-intake
                     csi.cert-manager.io/dns-names: email-provider-resend-lifecycle-intake,email-provider-resend-lifecycle-intake.datum-notification-system.svc,email-provider-resend-lifecycle-intake.datum-notification-system.svc.cluster.local
                     csi.cert-manager.io/fs-group: "65532"
   ```

   Add a `BackendTLSPolicy` for the Service
   `email-provider-resend-lifecycle-intake` with hostname
   `email-provider-resend-lifecycle-intake.datum-notification-system.svc.cluster.local`,
   like `resend-webhook-backend-tls`.

3. **Hostname.** The route `email-provider-resend-lifecycle-intake` attaches to
   `external-gateway` in `envoy-gateway-system`, listener `resend`, for
   `resend.staging.env.datum.net` and `resend.prod.env.datum.net`, and matches
   the `/lifecycle/` prefix. Patch `hostnames` for any other environment. The
   gateway sends `/lifecycle/` here and everything else to the webhook,
   because it prefers the longest prefix.

4. **Access policy.** The route is separate from the webhook's on purpose:
   `resend-ip-whitelist` admits only Resend's addresses and targets the
   webhook's route alone. The intake's route has no address allowlist, so the
   bearer token is its only guard. Decide before enabling whether to add a
   `SecurityPolicy` for RudderStack's egress addresses.

5. **Network policy**, where ingress is denied by default as on staging:
   allow the gateway to pods labelled `app.kubernetes.io/name:
   lifecycle-intake` on port 8095, and the metrics scraper on port 8443.

6. **Metrics scrape:** a `VMPodScrape` for the same label, port `metrics`,
   path `/metrics`, scheme `http`.

7. **Enable switch:** add the component to the Flux Kustomization that builds
   `./default`, in the same change as steps 1 and 2:

   ```yaml
   spec:
     components:
       - ../components/lifecycle-intake
   ```

8. **RudderStack:** point the Webhook destination at
   `https://resend.<env>.env.datum.net/lifecycle/v1/rudderstack` with the
   header `Authorization: Bearer <token>`.

### Before setting `DRY_RUN` to `false`

The intake refuses to start without steps 9 to 13, and starts only once the
buckets exist, the Contact cache has synced and the event definitions exist.
It can't tell that step 15 was missed.

9. **NATS buckets:** apply `lifecycle-intake/nats` from the bundle with NACK
   in the NATS namespace, as `rudderstack-provider-nats-config` does. It
   creates `lifecycle-sent` (no TTL) and `lifecycle-parked` (30 days), both with
   file storage and `preventDelete`, and `lifecycle-messages` (7 days). Check that the
   NATS cluster offers 3 replicas, and alert when any bucket's stream
   (`KV_lifecycle-sent`, `KV_lifecycle-messages`, `KV_lifecycle-parked`)
   passes 80% of its `maxBytes`, on the JetStream bytes metric the cluster's
   NATS exporter publishes. Sent keys never expire: about 1.2 KB per person,
   so 64 MiB holds about 50,000 people. If the cluster's backup job fails on a
   stream it doesn't list, or on a listed one that doesn't exist, exclude
   `KV_lifecycle-parked` before creating the bucket, then include it.

10. **Mounts for NATS and Milo:** add the component
    `components/lifecycle-intake-live` after the intake's. It gives the pod
    the volumes, mounts and file paths below, changes nothing else, and
    leaves `DRY_RUN` alone:

    ```yaml
    spec:
      components:
        - ../components/lifecycle-intake
        - ../components/lifecycle-intake-live
    ```

    A Flux Kustomization whose `path` is `./components/lifecycle-intake`
    lists only `../lifecycle-intake-live`.
    Listed before the intake's component, or without it, this one adds
    nothing and reports no error.

    The patches and ConfigMaps in this table must land in the same change as
    the component. Without them the pod can't mount its volumes and doesn't
    start, even in dry run:

    | Volume | The environment patches in |
    |---|---|
    | `nats-client-tls` | `issuer-name`, `issuer-kind` and `common-name` of a client certificate NATS accepts |
    | `nats-ca` | The name of a ConfigMap with the NATS server's CA in `ca.crt` |
    | `milo-client-tls` | `issuer-name`, `issuer-kind` and `common-name` of a client certificate Milo accepts, not in `system:masters` |
    | `milo-ca` | The name of a ConfigMap with Milo's CA in `ca.crt` |
    | `milo-kubeconfig` | The name of a ConfigMap with a kubeconfig in `kubeconfig` |

    The kubeconfig reads the CA from `/etc/kubernetes/pki/trust/ca.crt`, and
    the certificate and key from `/etc/kubernetes/pki/client/tls.crt` and
    `tls.key`. Set `NATS_URL` too, such as
    `tls://nats.nats-system.svc.cluster.local:4222`. The NATS client needs
    read and write on the three buckets only. Where its permissions are
    scoped, `KV_lifecycle-parked` also needs stream purge
    (`$JS.API.STREAM.PURGE.KV_lifecycle-parked`), to remove entries, and
    consumer create (`$JS.API.CONSUMER.CREATE.KV_lifecycle-parked.>`), to list
    them. Both `KV_lifecycle-sent` and `KV_lifecycle-parked` need reads from the
    leader (`$JS.API.STREAM.MSG.GET.<stream>`), to keep events in order. The
    intake refuses to start without any of these. It tests purge on a key
    no entry has, so nothing is removed. NATS doesn't answer a denied request,
    so a missing permission shows as a timeout.

11. **Milo role:** apply `lifecycle-intake/milo-rbac` to Milo and bind the
    ClusterRole `email-provider-resend-lifecycle-intake` (get, list and watch
    on `contacts`, and get on `users` and `platformaccesses`, nothing more) to
    the Milo certificate's identity with a ClusterRoleBinding, since the cache
    watches every namespace. Users are read one at a time, never listed or
    watched, to match a Contact to the User's current address. Without
    `platformaccesses`, every call parked for 14 days counts as lost unless
    its User was deleted. The intake holds no address: the cache keeps a hash,
    and nothing logs or counts one.

12. **Resend key:** add `RESEND_API_KEY` to the `lifecycle-intake` Secret.

13. **Network policy:** allow egress to NATS on 4222, to Milo's API server,
    and to `api.resend.com` on 443.

14. **Rate share:** `RESEND_REQUESTS_PER_SECOND` (default 2, at most 5) is
    the intake's share of Resend's 10 requests per second team limit, which
    transactional email shares. Each send takes two requests from it, a read
    of the Resend contact and the event, so the default sends about one
    event a second, over 80,000 a day, against production's under 25,000
    events a month.

15. **Recipient limit:** where not everyone should be emailed, such as
    staging, set `ALLOWED_RECIPIENT_DOMAINS`; see
    [Limiting who is emailed](#limiting-who-is-emailed). Then check the
    startup log for `Sending only for people at the allowed recipient domains`
    with the right number of `domains`. An older image ignores the setting
    silently and sends for everyone, so don't go on without that line.

Then set `DRY_RUN` to `"false"`.

## Turning it off

Back in dry run, or removed, the intake no longer sends or expires
[parked](#parking) calls. They stay in `lifecycle-parked`, with user IDs, until
the bucket's TTL drops them 30 days after they were parked, uncounted.

1. Set `DRY_RUN` to `"true"`, or remove the intake, and wait until no live pod
   is left.
2. Unless it will be live again within a few days, purge the parked calls, with
   a NATS identity allowed to:

   ```sh
   nats request '$JS.API.STREAM.PURGE.KV_lifecycle-parked' ""
   ```

   The reply must say `"success":true`; the command exits 0 even when NATS
   refuses. `nats stream purge --force` still asks for confirmation on a
   bucket, so it fails without a terminal, as in a pod.

   Those events are never sent and not counted as missed. Calls left in place
   are sent, or expire, once the intake is live again.
3. Keep `lifecycle-sent`. Without it, once-only events could be sent again.

Backups of the bucket hold the user IDs until the backups expire.

To roll back to an image that parks calls but predates the TTL, roll back the
whole bundle, not only the image: while live, that image refuses to start on a
`lifecycle-parked` bucket with any TTL. It starts once NACK has removed the TTL.

## Rotating the token

1. Move the current token to `LIFECYCLE_INTAKE_TOKEN_PREVIOUS` and put a new
   one in `LIFECYCLE_INTAKE_TOKEN`, then restart the pod.
2. Point RudderStack at the new token.
3. Once 401s stay at zero, remove `LIFECYCLE_INTAKE_TOKEN_PREVIOUS` and
   restart the pod.
