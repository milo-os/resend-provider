package webhook

import (
	"context"
	"fmt"
	"io"
	"net/http"

	svix "github.com/svix/svix-webhooks/go"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.miloapis.com/email-provider-resend/internal/resend"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type Webhook struct {
	Handler  Handler
	Endpoint string
	svix     *svix.Webhook
}

type Request struct {
	EmailEvent   *resend.ParsedEvent
	ContactEvent *resend.ParsedContactEvent
}

type Response struct {
	HttpStatus int `json:"HttpStatus"`
}

type HandlerFunc func(context.Context, Request) Response

func (f HandlerFunc) Handle(ctx context.Context, req Request) Response {
	return f(ctx, req)
}

type Handler interface {
	Handle(context.Context, Request) Response
}

// SetupSvix sets svix client in the Webhook struct.
func (w *Webhook) SetupSvix(svixClient *svix.Webhook) {
	w.svix = svixClient
}

const (
	contactStatusProviderIDIndexKey = "contact-status-providerID"
)

// SetupIndexes sets up the required field indexes for webhook operations
func SetupIndexes(mgr ctrl.Manager) error {
	// Index ContactGroupMembership objects by .status.providerID so that the webhook handler can
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&notificationmiloapiscomv1alpha1.Contact{},
		contactStatusProviderIDIndexKey,
		func(rawObj client.Object) []string {
			contact := rawObj.(*notificationmiloapiscomv1alpha1.Contact)
			if contact.Status.ProviderID == "" {
				return nil
			}
			return []string{contact.Status.ProviderID}
		},
	); err != nil {
		return fmt.Errorf("failed to createcontact group membership  index for providerID: %w", err)
	}

	return nil
}

// SetupWithManager sets up the webhook with the Manager
func (w *Webhook) SetupWithManager(mgr ctrl.Manager) error {
	hookServer := mgr.GetWebhookServer()
	hookServer.Register(w.Endpoint, w)

	return nil
}

func (wh *Webhook) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	log := logf.FromContext(r.Context()).WithName("resend-http-webhook")
	log.Info("Handling request", "method", r.Method, "remoteAddr", r.RemoteAddr)

	// panic recovery
	defer func() {
		if r := recover(); r != nil {
			log.Error(nil, "Panic in webhook handler", "panic", r)
			wh.writeResponse(w, InternalServerErrorResponse())
		}
	}()

	if r.Method != http.MethodPost {
		log.Error(nil, "Method not allowed", "method", r.Method)
		w.Header().Set("Allow", http.MethodPost)
		wh.writeResponse(w, MethodNotAllowedResponse())
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		log.Error(err, "Failed to read request body")
		wh.writeResponse(w, InternalServerErrorResponse())
		return
	}
	defer func() {
		if err := r.Body.Close(); err != nil {
			log.Error(err, "Failed to close request body")
		}
	}()

	// Verify the signature of the request using svix
	if err := wh.svix.Verify(body, r.Header); err != nil {
		log.Error(err, "Failed to verify request")
		wh.writeResponse(w, UnauthorizedResponse())
		return
	}

	eventType, err := resend.ParseEventType(body)
	if err != nil {
		log.Error(err, "Failed to parse event")
		wh.writeResponse(w, BadRequestResponse())
		return
	}

	switch {
	case resend.IsAllowedEvent(resend.EmailEventType(eventType)):
		emailEvent, err := resend.ParseEmailEvent(body)
		if err != nil {
			log.Error(err, "Failed to parse email event", "event", eventType)
			wh.writeResponse(w, BadRequestResponse())
			return
		}
		wh.writeResponse(w, wh.Handler.Handle(r.Context(), Request{EmailEvent: emailEvent}))

	case resend.IsAllowedContactEvent(resend.ContactEventType(eventType)):
		contactEvent, err := resend.ParseContactEvent(body)
		if err != nil {
			log.Error(err, "Failed to parse contact event", "event", eventType)
			wh.writeResponse(w, BadRequestResponse())
			return
		}
		wh.writeResponse(w, wh.Handler.Handle(r.Context(), Request{ContactEvent: contactEvent}))

	case eventType == resend.ContactTopicsUpdated:
		data, err := resend.ParseContactTopicsEvent(body)
		if err != nil {
			log.Error(err, "Failed to parse event", "event", eventType)
			wh.writeResponse(w, BadRequestResponse())
			return
		}
		// Milo's Contact has no field for topic subscriptions, and the event
		// names the contact only by address, so it is acknowledged and logged.
		log.V(1).Info("Acknowledged event with nowhere to record it", "event", eventType, "topics", data.Topics)
		wh.writeResponse(w, OkResponse())

	case eventType == resend.SuppressionAdded:
		data, err := resend.ParseSuppressionEvent(body)
		if err != nil {
			log.Error(err, "Failed to parse event", "event", eventType)
			wh.writeResponse(w, BadRequestResponse())
			return
		}
		// Milo's Contact has no field for suppressions, and the event names the
		// contact only by address, so it is acknowledged and logged. A
		// suppression caused by an Email is recorded on that Email by its
		// email.bounced or email.complained event.
		log.V(1).Info("Acknowledged event with nowhere to record it", "event", eventType,
			"suppressionID", data.ID, "origin", data.Origin, "sourceID", data.SourceID)
		wh.writeResponse(w, OkResponse())

	default:
		// Resend sends every event type the webhook subscribes to. Refusing
		// one makes Resend retry it and then mark the delivery failed.
		log.V(1).Info("Ignoring unsupported event type", "event", eventType)
		wh.writeResponse(w, OkResponse())
	}
}

func (wh *Webhook) writeResponse(w http.ResponseWriter, response Response) {
	w.WriteHeader(response.HttpStatus)
}
