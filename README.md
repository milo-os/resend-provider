# Complete Kubernetes operator implementation that integrates Resend email service with the Milo platform for automated email delivery

## Architecture

* **Controller Manager**: Reconciles Email CRDs by fetching templates, rendering content, and sending emails via Resend

* **Webhook Server**: Processes Resend delivery events (sent/delivered/bounced) and updates Email status

* **Email Provider Interface**: Abstracted email provider supporting multiple backends (currently Resend)

### Key Features

* **Template Rendering**: Dynamic email content using EmailTemplate CRDs with variable substitution

* **Resend Hosted Templates**: An EmailTemplate with `spec.providerTemplateRef` (`provider: Resend`, and `id` set to a template ID or alias) is sent as that Resend template, with the Email's variables, instead of the inline HTML. Before each send, the controller checks that the Resend template exists, is published, and declares the same variables as the EmailTemplate. If a check fails, nothing is sent: the Email's `Delivered` condition goes `False` with reason `ProviderTemplateNotFound`, `ProviderTemplateNotPublished`, `ProviderTemplateVariableDrift`, or `ProviderTemplateUnsupported`, and the Email is retried. The controller never falls back to the inline HTML on its own. To roll back, remove `providerTemplateRef`. Resend renders the email in this mode and can't return it straight after the send, so the controller renders `status.subject`, `status.htmlBody`, and `status.textBody` itself from the Resend template it already fetched for the checks, as the inline path does. Each `{{{NAME}}}` (or `{{NAME}}`) placeholder gets the value Resend received, which is HTML-escaped, or the variable's fallback when the Email leaves it out. A placeholder with neither, such as one of Resend's contact variables, is left as is. This costs no extra Resend request. The template lookup is cached for a minute, so a template republished within that minute records its previous version. When the Resend template has no plain-text body, `status.textBody` stays empty, even if Resend generates one for the email it sends.

  Resend inserts variables with `{{{VAR}}}`, which doesn't escape them, so the controller HTML-escapes every variable value before sending it to Resend. A name containing markup then shows as text instead of adding links to the email. A variable of type `url` must also be an absolute `http` or `https` URL. Any other value, such as `javascript:` or `data:`, fails the send with reason `ProviderTemplateInvalidVariable`. Because values arrive escaped, a value used in a Resend template's subject shows entities such as `&amp;`, so keep user-supplied values out of subjects.

* **Idempotency**: Sends the Email UID as Resend's `Idempotency-Key`, so a retry within 24 hours doesn't send the email again. Contacts and segment memberships are looked up before they're created.

* **Contacts keyed by Milo user**: Each Resend contact whose Contact belongs to a User carries the `milo_user_id` property, set to the User's name, so lifecycle events that carry only a user ID can find the person. The controller sets it after every create and update with a request that carries only the property, and creates the property definition first if the account lacks it. Syncing never sends `unsubscribed` or `topics`, so it never subscribes anyone again. A change of address can't be made in place in Resend, so the controller reads the old contact's unsubscribe flag, topic choices and properties, gives them to a contact for the new address, records the new contact and the old one on the Contact in one status write, and only then deletes the old contact. If the new address already has a contact, it only gains opt-outs. Just before the delete the controller reads the old contact again and gives the new one every opt-out still on it, such as an unsubscribe from mail sent to the old address after the copy; if that read fails, nothing is deleted. Because it can't tell those from opt-outs already copied, an opt-out on the old contact wins over a later opt-in on the new one. A failure at any step leaves the old contact in place and is retried. A change that keeps the address, such as a new name, updates the contact in place. To set the property on contacts created before this, run `email-provider-resend backfill-contact-properties` with the manager's kubeconfig and `RESEND_API_KEY`. It only logs what it would write until you add `--apply`, and makes one Resend request per second by default (`--requests-per-second`), because Resend's limit of 10 per second is shared with transactional email. Running it again is safe.

* **Contact changes applied once**: The controller records the Contact generation it last applied to Resend in a `ResendContactSynced` condition that only it writes, so a Resend event handled during a change can't hide that change. To find Contacts an event hid before this, run `email-provider-resend repair-contacts` with the manager's kubeconfig and `RESEND_API_KEY`. It compares each Contact's address and names with its Resend contact and logs counts only. With `--apply` it hands each stale Contact back to the controller, which updates or moves it the usual way, keeping unsubscribes and topic choices, and finishes moves whose old contact was never deleted. It never hands back a Contact whose Resend contact is gone, since the controller would create a new, subscribed one, nor Contacts that share a Resend contact under different names; it only counts them. It reads one Resend contact per second by default (`--requests-per-second`, at most 2) and hands back six Contacts a minute (`--marks-per-minute`, at most 12), because each one makes the controller call Resend several times. It hands back one Contact at a time and waits for the controller to apply it before the next. If the controller doesn't apply one within two minutes, as with a controller from before `ResendContactSynced`, the command stops and leaves that one marked; a rerun waits for it before marking any other, so reruns don't pile up unapplied marks. Only one `--apply` run works at a time: it holds a Lease named `email-provider-resend-repair-contacts` in `milo-system` (`--lock-namespace`), and another run refuses to start while it is held. The command's identity needs to get, create, update and delete Leases there, which the manager's Milo role already allows. A run renews its Lease every 5 seconds and stops if it can't for 20. A killed run blocks the next for about a minute, plus any difference between the two machines' clocks: its Lease expires 30 seconds after its last renewal, and the next run then watches it for 30 seconds more before taking it, so a run whose clock is ahead can't take a live one. The dry run takes no lock. Run `--apply` only once the deployed controller includes this command's release, which also keeps opt-outs made on an old address during a move.

* **Status Tracking**: Kubernetes conditions for email delivery states (Pending/Delivered/Failed)

* **Refused addresses**: If Resend refuses the `to` address as invalid, the Email's `Delivered` condition goes `False` with reason `EmailRecipientRefused` and the send isn't retried. Every other send error is retried, including a refused `cc` or `bcc` address. Emails can't be edited, and correcting the User's address doesn't restart a failed Email, so create a new one.

* **Send failure metric**: The manager's `/metrics` counts failed sends in `resend_provider_email_send_failures_total`, labelled by `template` (the EmailTemplate's name) and `reason` (the reason on the `Delivered` condition). Every failed send counts, so an Email that is retried adds one each time. A refused `to` address counts once, as `EmailRecipientRefused`; a refused `cc` or `bcc` address counts as `DeliveryFailed` on every retry. Failures to read the EmailTemplate or the recipient, such as a missing User, are not counted.

* **Event Correlation**: Indexes emails by providerID for efficient webhook event processing

* **Priority Support**: Configurable retry delays based on email priority

* **Security**: SVIX webhook signature verification for event authenticity

### Components

* Dual-mode deployment: controller manager + separate webhook server

* RBAC for Email, EmailTemplate, and User CRD access

* Metrics and health endpoints with TLS support

* Leader election for HA deployments

Provides reliable, observable email delivery for the Milo notification system.
