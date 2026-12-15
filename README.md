# Complete Kubernetes operator implementation that integrates Resend email service with the Milo platform for automated email delivery

## Architecture

* **Controller Manager**: Reconciles Email CRDs by fetching templates, rendering content, and sending emails via Resend

* **Webhook Server**: Processes Resend delivery events (sent/delivered/bounced) and updates Email status

* **Email Provider Interface**: Abstracted email provider supporting multiple backends (currently Resend)

### Key Features

* **Template Rendering**: Dynamic email content using EmailTemplate CRDs with variable substitution

* **Resend Hosted Templates**: An EmailTemplate with `spec.providerTemplateRef` (`provider: Resend`, and `id` set to a template ID or alias) is sent as that Resend template, with the Email's variables, instead of the inline HTML. Before each send, the controller checks that the Resend template exists, is published, and declares the same variables as the EmailTemplate. If a check fails, nothing is sent: the Email's `Delivered` condition goes `False` with reason `ProviderTemplateNotFound`, `ProviderTemplateNotPublished`, `ProviderTemplateVariableDrift`, or `ProviderTemplateUnsupported`, and the Email is retried. The controller never falls back to the inline HTML on its own. To roll back, remove `providerTemplateRef`. Because Resend renders the email in this mode, the controller reads each sent email back from Resend (one `GET /emails/{id}` per send attempt) and records the rendered `status.subject`, `status.htmlBody`, and `status.textBody`, as the inline path does. If that read-back fails, for example on a rate limit, the email still counts as accepted: the failure is logged and those three fields stay empty.

  Resend inserts variables with `{{{VAR}}}`, which doesn't escape them, so the controller HTML-escapes every variable value before sending it to Resend. A name containing markup then shows as text instead of adding links to the email. A variable of type `url` must also be an absolute `http` or `https` URL. Any other value, such as `javascript:` or `data:`, fails the send with reason `ProviderTemplateInvalidVariable`. Because values arrive escaped, a value used in a Resend template's subject shows entities such as `&amp;`, so keep user-supplied values out of subjects.

* **Idempotency**: Sends the Email UID as Resend's `Idempotency-Key`, so a retry within 24 hours doesn't send the email again. Contacts and segment memberships are looked up before they're created.

* **Status Tracking**: Kubernetes conditions for email delivery states (Pending/Delivered/Failed)

* **Event Correlation**: Indexes emails by providerID for efficient webhook event processing

* **Priority Support**: Configurable retry delays based on email priority

* **Security**: SVIX webhook signature verification for event authenticity

### Components

* Dual-mode deployment: controller manager + separate webhook server

* RBAC for Email, EmailTemplate, and User CRD access

* Metrics and health endpoints with TLS support

* Leader election for HA deployments

Provides reliable, observable email delivery for the Milo notification system.
