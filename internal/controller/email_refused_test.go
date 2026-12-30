package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"time"

	ginko "github.com/onsi/ginkgo/v2"
	gomega "github.com/onsi/gomega"

	iammiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"go.miloapis.com/email-provider-resend/internal/config"
	"go.miloapis.com/email-provider-resend/internal/emailprovider"
)

// sendAnswer is what the fake Resend API answers to one send.
type sendAnswer struct {
	status int
	body   map[string]any
}

var (
	refusedAnswer = sendAnswer{http.StatusUnprocessableEntity, map[string]any{
		"name":    "validation_error",
		"message": "Invalid `to` field. Please use our testing email address instead of domains like `example.com`.",
	}}
	acceptedAnswer = sendAnswer{http.StatusOK, map[string]any{"id": "delivery-1"}}
)

var _ = ginko.Describe("EmailController refused recipients", func() {
	var (
		ctx context.Context
		req ctrl.Request

		mu      sync.Mutex
		answers []sendAnswer // one per send, the last one repeating
		keys    []string     // the Idempotency-Key of each send
		baseURL *url.URL
	)

	ginko.BeforeEach(func() {
		ctx = context.Background()
		req = ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "refused-email"}}
		answers, keys = []sendAnswer{refusedAnswer}, nil

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/emails" {
				http.NotFound(w, r)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			keys = append(keys, r.Header.Get("Idempotency-Key"))
			answer := answers[min(len(keys), len(answers))-1]
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(answer.status)
			_ = json.NewEncoder(w).Encode(answer.body)
		}))
		ginko.DeferCleanup(srv.Close)
		var err error
		baseURL, err = url.Parse(srv.URL + "/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	})

	sends := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), keys...)
	}

	newEmail := func() *notificationmiloapiscomv1alpha1.Email {
		return &notificationmiloapiscomv1alpha1.Email{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "refused-email", UID: types.UID("uid-refused")},
			Spec: notificationmiloapiscomv1alpha1.EmailSpec{
				TemplateRef: notificationmiloapiscomv1alpha1.TemplateReference{Name: "refused-template"},
				Recipient: notificationmiloapiscomv1alpha1.EmailRecipient{
					UserRef: notificationmiloapiscomv1alpha1.EmailUserReference{Name: "refused-user"},
				},
				Priority: notificationmiloapiscomv1alpha1.EmailPriorityNormal,
			},
		}
	}

	newClient := func(email *notificationmiloapiscomv1alpha1.Email, funcs interceptor.Funcs) client.Client {
		sch := scheme.Scheme
		gomega.Expect(iammiloapiscomv1alpha1.AddToScheme(sch)).To(gomega.Succeed())
		gomega.Expect(notificationmiloapiscomv1alpha1.AddToScheme(sch)).To(gomega.Succeed())
		return fake.NewClientBuilder().
			WithScheme(sch).
			WithStatusSubresource(&notificationmiloapiscomv1alpha1.Email{}).
			WithObjects(email,
				&notificationmiloapiscomv1alpha1.EmailTemplate{
					ObjectMeta: metav1.ObjectMeta{Name: "refused-template"},
					Spec:       notificationmiloapiscomv1alpha1.EmailTemplateSpec{Subject: "Welcome"},
				},
				&iammiloapiscomv1alpha1.User{
					ObjectMeta: metav1.ObjectMeta{Name: "refused-user"},
					Spec:       iammiloapiscomv1alpha1.UserSpec{Email: "recipient@example.com"},
				}).
			WithInterceptorFuncs(funcs).
			Build()
	}

	// Each call is a new controller instance, as after a restart. The delays
	// differ so a test can tell which priority's delay was used.
	newController := func(c client.Client) *EmailController {
		conf, err := config.NewEmailControllerConfig(3*time.Second, 2*time.Second, time.Second)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		service := emailprovider.NewService(emailprovider.NewResendEmailProviderWithBaseURL("re_test", baseURL), "from@example.com", "reply@example.com")
		return &EmailController{Client: c, APIReader: c, EmailProvider: *service, Config: *conf}
	}

	fetch := func(c client.Client) *notificationmiloapiscomv1alpha1.Email {
		email := &notificationmiloapiscomv1alpha1.Email{}
		gomega.Expect(c.Get(ctx, req.NamespacedName, email)).To(gomega.Succeed())
		return email
	}

	delivered := func(email *notificationmiloapiscomv1alpha1.Email) *metav1.Condition {
		cond := meta.FindStatusCondition(email.Status.Conditions, notificationmiloapiscomv1alpha1.EmailDeliveredCondition)
		gomega.Expect(cond).NotTo(gomega.BeNil())
		return cond
	}

	expectRefused := func(email *notificationmiloapiscomv1alpha1.Email) {
		cond := delivered(email)
		gomega.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse))
		gomega.Expect(cond.Reason).To(gomega.Equal(EmailRecipientRefusedReason))
		gomega.Expect(cond.Message).To(gomega.ContainSubstring("Invalid `to` field"))
		gomega.Expect(email.Status.ProviderID).To(gomega.BeEmpty())
	}

	// An Email that was being retried before the upgrade.
	ginko.It("sends a stuck DeliveryFailed Email once more and then never again", func() {
		email := newEmail()
		email.Status.Conditions = []metav1.Condition{{
			Type:               notificationmiloapiscomv1alpha1.EmailDeliveredCondition,
			Status:             metav1.ConditionFalse,
			Reason:             notificationmiloapiscomv1alpha1.EmailDeliveryFailedReason,
			Message:            "Email delivery failed",
			LastTransitionTime: metav1.Now(),
		}}
		c := newClient(email, interceptor.Funcs{})

		res, err := newController(c).Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(res).To(gomega.Equal(ctrl.Result{}))
		gomega.Expect(sends()).To(gomega.HaveLen(1))
		refused := fetch(c)
		expectRefused(refused)

		res, err = newController(c).Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(res).To(gomega.Equal(ctrl.Result{}))
		gomega.Expect(sends()).To(gomega.HaveLen(1))
		gomega.Expect(fetch(c).ResourceVersion).To(gomega.Equal(refused.ResourceVersion))
	})

	ginko.DescribeTable("retries a temporary error with the same Idempotency-Key until Resend accepts",
		func(priority notificationmiloapiscomv1alpha1.EmailPriority, delay time.Duration, status int, name, message string) {
			failure := sendAnswer{status, map[string]any{"name": name, "message": message}}
			answers = []sendAnswer{failure, failure, acceptedAnswer}
			email := newEmail()
			email.Spec.Priority = priority
			c := newClient(email, interceptor.Funcs{})
			controller := newController(c)

			// The second failure shows DeliveryFailed doesn't stop the retries.
			for range 2 {
				res, err := controller.Reconcile(ctx, req)
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
				gomega.Expect(res).To(gomega.Equal(ctrl.Result{RequeueAfter: delay}))
				cond := delivered(fetch(c))
				gomega.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse))
				gomega.Expect(cond.Reason).To(gomega.Equal(notificationmiloapiscomv1alpha1.EmailDeliveryFailedReason))
				gomega.Expect(cond.Message).To(gomega.ContainSubstring(message))
			}

			res, err := controller.Reconcile(ctx, req)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(res).To(gomega.Equal(ctrl.Result{}))
			gomega.Expect(sends()).To(gomega.Equal([]string{"uid-refused", "uid-refused", "uid-refused"}))
			sent := fetch(c)
			gomega.Expect(sent.Status.ProviderID).To(gomega.Equal("delivery-1"))
			gomega.Expect(delivered(sent).Reason).To(gomega.Equal(notificationmiloapiscomv1alpha1.EmailDeliveryPendingReason))
		},
		ginko.Entry("invalid API key", notificationmiloapiscomv1alpha1.EmailPriorityNormal, 2*time.Second,
			http.StatusUnauthorized, "validation_error", "API key is invalid"),
		ginko.Entry("server error", notificationmiloapiscomv1alpha1.EmailPriorityHigh, time.Second,
			http.StatusInternalServerError, "application_error", "An unexpected error occurred."),
		ginko.Entry("refused from address", notificationmiloapiscomv1alpha1.EmailPriorityLow, 3*time.Second,
			http.StatusUnprocessableEntity, "validation_error", "Invalid `from` field."),
	)

	ginko.It("records the refusal on the next reconcile after a failed status write", func() {
		failedOnce := false
		c := newClient(newEmail(), interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if !failedOnce {
					failedOnce = true
					return errors.New("milo unavailable")
				}
				return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
			},
		})
		controller := newController(c)

		_, err := controller.Reconcile(ctx, req)
		gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("milo unavailable")))
		gomega.Expect(fetch(c).Status.Conditions).To(gomega.BeEmpty())

		res, err := controller.Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(res).To(gomega.Equal(ctrl.Result{}))
		expectRefused(fetch(c))
		gomega.Expect(sends()).To(gomega.Equal([]string{"uid-refused", "uid-refused"}))
	})

	ginko.It("counts a refused API key as a delivery failure", func() {
		answers = []sendAnswer{{http.StatusUnauthorized, map[string]any{
			"name": "validation_error", "message": "API key is invalid",
		}}}
		c := newClient(newEmail(), interceptor.Funcs{})
		before := sendFailures("refused-template", notificationmiloapiscomv1alpha1.EmailDeliveryFailedReason)
		totalBefore := totalSendFailures()

		_, err := newController(c).Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(sendFailures("refused-template", notificationmiloapiscomv1alpha1.EmailDeliveryFailedReason) - before).
			To(gomega.BeEquivalentTo(1))
		gomega.Expect(totalSendFailures() - totalBefore).To(gomega.BeEquivalentTo(1))
	})

	ginko.It("counts a refused recipient once, under its own reason", func() {
		c := newClient(newEmail(), interceptor.Funcs{})
		controller := newController(c)
		before := sendFailures("refused-template", EmailRecipientRefusedReason)
		totalBefore := totalSendFailures()

		for range 2 {
			_, err := controller.Reconcile(ctx, req)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(sendFailures("refused-template", EmailRecipientRefusedReason) - before).To(gomega.BeEquivalentTo(1))
			gomega.Expect(totalSendFailures() - totalBefore).To(gomega.BeEquivalentTo(1))
		}
	})

	ginko.It("counts a failed send whose status write also fails", func() {
		answers = []sendAnswer{{http.StatusInternalServerError, map[string]any{
			"name": "application_error", "message": "An unexpected error occurred.",
		}}}
		c := newClient(newEmail(), interceptor.Funcs{
			SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
				return errors.New("milo unavailable")
			},
		})
		before := sendFailures("refused-template", notificationmiloapiscomv1alpha1.EmailDeliveryFailedReason)

		_, err := newController(c).Reconcile(ctx, req)
		gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("milo unavailable")))
		gomega.Expect(sendFailures("refused-template", notificationmiloapiscomv1alpha1.EmailDeliveryFailedReason) - before).
			To(gomega.BeEquivalentTo(1))
	})

	ginko.It("leaves an already sent Email unchanged", func() {
		email := newEmail()
		email.Status.ProviderID = "delivery-0"
		email.Status.Conditions = []metav1.Condition{{
			Type:               notificationmiloapiscomv1alpha1.EmailDeliveredCondition,
			Status:             metav1.ConditionFalse,
			Reason:             notificationmiloapiscomv1alpha1.EmailDeliveryFailedReason,
			Message:            "Email bounced",
			LastTransitionTime: metav1.Now(),
		}}
		c := newClient(email, interceptor.Funcs{})
		before := fetch(c)

		res, err := newController(c).Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(res).To(gomega.Equal(ctrl.Result{}))
		gomega.Expect(sends()).To(gomega.BeEmpty())
		gomega.Expect(fetch(c)).To(gomega.Equal(before))
	})
})
