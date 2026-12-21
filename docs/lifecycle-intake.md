# Lifecycle intake

`lifecycle-intake` receives calls from RudderStack's Webhook destination at
`POST /lifecycle/v1/rudderstack`. This version authenticates, parses,
classifies and counts calls, and sends nothing to Resend. It holds no Resend
API key.

| Answer | When |
|---|---|
| 200 | Calls accepted and counted, including calls with no Resend output |
| 400 | Body isn't JSON, or a call has no `type` |
| 401 | No accepted bearer token |
| 404 / 405 | Another path, or a method other than POST |
| 413 | Body over 256 KiB, or more than 100 calls in one body |
| 415 | Content type isn't `application/json` |
| 429 | Over 20 authenticated requests per second (burst 100); `Retry-After: 1` |

A body holds one call object or an array of up to 100. The intake serves
TLS only, unless started with `--insecure-http` for local use, and accepts
at most 256 connections at once.

## Logs

User IDs and message IDs are logged only as `userIdHash` and `messageIdHash`:
the first 12 hex characters of an HMAC-SHA256 keyed with
`LIFECYCLE_LOG_HMAC_KEY`. Traits, properties and context are never decoded,
and the `Authorization` header and the body are never logged. The logger also
redacts any email address. Rotating the log key only breaks correlation of
log lines across the change.

## Metrics

| Metric | Labels |
|---|---|
| `resend_provider_lifecycle_requests_total` | `code` |
| `resend_provider_lifecycle_calls_total` | `type`, `result` (`mapped`, `ignored`, `anonymous`) |
| `resend_provider_lifecycle_events_total` | `event`, `dry_run` |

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

`DRY_RUN` stays `true`. This version refuses to start with `DRY_RUN=false`.

## Rotating the token

1. Move the current token to `LIFECYCLE_INTAKE_TOKEN_PREVIOUS` and put a new
   one in `LIFECYCLE_INTAKE_TOKEN`, then restart the pod.
2. Point RudderStack at the new token.
3. Once 401s stay at zero, remove `LIFECYCLE_INTAKE_TOKEN_PREVIOUS` and
   restart the pod.
