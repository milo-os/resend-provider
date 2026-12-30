package controller

import (
	"context"
	"time"

	ginko "github.com/onsi/ginkgo/v2"
	gomega "github.com/onsi/gomega"
	iammiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"go.miloapis.com/email-provider-resend/internal/config"
	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	"go.miloapis.com/email-provider-resend/internal/emailprovider/mockprovider"
)

var _ = ginko.Describe("EmailController.Reconcile with a provider template", func() {
	var (
		ctx        context.Context
		fakeProv   *mockprovider.MockEmailProvider
		controller *EmailController
		k8sClient  client.Client
		req        ctrl.Request
	)

	ginko.BeforeEach(func() {
		ctx = context.Background()
		req = ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "welcome-email"}}

		email := &notificationmiloapiscomv1alpha1.Email{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "welcome-email", UID: types.UID("uid-welcome")},
			Spec: notificationmiloapiscomv1alpha1.EmailSpec{
				TemplateRef: notificationmiloapiscomv1alpha1.TemplateReference{Name: "welcome-template"},
				Recipient:   notificationmiloapiscomv1alpha1.EmailRecipient{EmailAddress: "recipient@example.com"},
				Variables:   []notificationmiloapiscomv1alpha1.EmailVariable{{Name: "UserName", Value: "Ada"}},
				Priority:    notificationmiloapiscomv1alpha1.EmailPriorityNormal,
			},
		}

		template := &notificationmiloapiscomv1alpha1.EmailTemplate{
			ObjectMeta: metav1.ObjectMeta{Name: "welcome-template"},
			Spec: notificationmiloapiscomv1alpha1.EmailTemplateSpec{
				Subject:  "Inline subject",
				HTMLBody: "<p>Inline {{.UserName}}</p>",
				TextBody: "Inline {{.UserName}}",
				Variables: []notificationmiloapiscomv1alpha1.TemplateVariable{
					{Name: "UserName", Required: true, Type: notificationmiloapiscomv1alpha1.EmailTemplateVariableTypeString},
				},
				ProviderTemplateRef: &notificationmiloapiscomv1alpha1.EmailTemplateProviderTemplateRef{
					Provider: notificationmiloapiscomv1alpha1.EmailTemplateProviderResend,
					ID:       "user-welcome",
				},
			},
		}

		sch := scheme.Scheme
		gomega.Expect(iammiloapiscomv1alpha1.AddToScheme(sch)).To(gomega.Succeed())
		gomega.Expect(notificationmiloapiscomv1alpha1.AddToScheme(sch)).To(gomega.Succeed())
		k8sClient = fake.NewClientBuilder().
			WithScheme(sch).
			WithStatusSubresource(&notificationmiloapiscomv1alpha1.Email{}).
			WithObjects(email, template).
			Build()

		fakeProv = &mockprovider.MockEmailProvider{
			SendEmailOutput: emailprovider.SendEmailOutput{DeliveryID: "delivery-123"},
			GetTemplateOutput: emailprovider.GetTemplateOutput{
				ID: "tmpl-1", Alias: "user-welcome", Published: true,
				Variables: []emailprovider.TemplateVariable{{Key: "UserName", Type: "string"}},
			},
		}
		service := emailprovider.NewService(fakeProv, "from@example.com", "reply@example.com")
		conf, err := config.NewEmailControllerConfig(time.Second, time.Second, time.Second)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		controller = &EmailController{Client: k8sClient, APIReader: k8sClient, EmailProvider: *service, Config: *conf}
	})

	ginko.It("sends the Resend template with the Email's variables instead of the inline HTML", func() {
		res, err := controller.Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(res).To(gomega.Equal(ctrl.Result{}))

		gomega.Expect(fakeProv.SendEmailCallCount).To(gomega.Equal(1))
		sent := fakeProv.LastSendEmailInput
		gomega.Expect(sent.Template).NotTo(gomega.BeNil())
		gomega.Expect(sent.Template.ID).To(gomega.Equal("user-welcome"))
		gomega.Expect(sent.Template.Variables).To(gomega.Equal(map[string]string{"UserName": "Ada"}))
		gomega.Expect(sent.HtmlBody).To(gomega.BeEmpty())
		gomega.Expect(sent.TextBody).To(gomega.BeEmpty())
		gomega.Expect(sent.Subject).To(gomega.BeEmpty())

		fetched := &notificationmiloapiscomv1alpha1.Email{}
		gomega.Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(gomega.Succeed())
		gomega.Expect(fetched.Status.ProviderID).To(gomega.Equal("delivery-123"))
		cond := meta.FindStatusCondition(fetched.Status.Conditions, notificationmiloapiscomv1alpha1.EmailDeliveredCondition)
		gomega.Expect(cond).NotTo(gomega.BeNil())
		gomega.Expect(cond.Reason).To(gomega.Equal(notificationmiloapiscomv1alpha1.EmailDeliveryPendingReason))
	})

	ginko.It("records the recipient and the rendered hosted template on the Email status", func() {
		fakeProv.GetTemplateOutput.Subject = "Welcome, {{{UserName}}}"
		fakeProv.GetTemplateOutput.HtmlBody = "<p>Hosted {{{UserName}}}</p>"
		fakeProv.GetTemplateOutput.TextBody = "Hosted {{{UserName}}}"

		_, err := controller.Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		fetched := &notificationmiloapiscomv1alpha1.Email{}
		gomega.Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(gomega.Succeed())
		gomega.Expect(fetched.Status.EmailAddress).To(gomega.Equal("recipient@example.com"))
		gomega.Expect(fetched.Status.Subject).To(gomega.Equal("Welcome, Ada"))
		gomega.Expect(fetched.Status.HTMLBody).To(gomega.Equal("<p>Hosted Ada</p>"))
		gomega.Expect(fetched.Status.TextBody).To(gomega.Equal("Hosted Ada"))

		// A second reconcile sees the provider ID and sends nothing more.
		_, err = controller.Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(fakeProv.SendEmailCallCount).To(gomega.Equal(1))
	})

	ginko.It("counts the send as accepted when the hosted template has no content", func() {
		res, err := controller.Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(res).To(gomega.Equal(ctrl.Result{}))

		fetched := &notificationmiloapiscomv1alpha1.Email{}
		gomega.Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(gomega.Succeed())
		gomega.Expect(fetched.Status.ProviderID).To(gomega.Equal("delivery-123"))
		gomega.Expect(fetched.Status.EmailAddress).To(gomega.Equal("recipient@example.com"))
		gomega.Expect(fetched.Status.Subject).To(gomega.BeEmpty())
		gomega.Expect(fetched.Status.HTMLBody).To(gomega.BeEmpty())
		cond := meta.FindStatusCondition(fetched.Status.Conditions, notificationmiloapiscomv1alpha1.EmailDeliveredCondition)
		gomega.Expect(cond).NotTo(gomega.BeNil())
		gomega.Expect(cond.Reason).To(gomega.Equal(notificationmiloapiscomv1alpha1.EmailDeliveryPendingReason))
	})

	ginko.It("records variable drift on the Email, sends nothing and retries", func() {
		fakeProv.GetTemplateOutput.Variables = []emailprovider.TemplateVariable{{Key: "USER_NAME", Type: "string"}}

		res, err := controller.Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(res.RequeueAfter).To(gomega.Equal(time.Second))
		gomega.Expect(fakeProv.SendEmailCallCount).To(gomega.Equal(0))

		fetched := &notificationmiloapiscomv1alpha1.Email{}
		gomega.Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(gomega.Succeed())
		gomega.Expect(fetched.Status.ProviderID).To(gomega.BeEmpty())
		gomega.Expect(fetched.Status.HTMLBody).To(gomega.BeEmpty())
		cond := meta.FindStatusCondition(fetched.Status.Conditions, notificationmiloapiscomv1alpha1.EmailDeliveredCondition)
		gomega.Expect(cond).NotTo(gomega.BeNil())
		gomega.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse))
		gomega.Expect(cond.Reason).To(gomega.Equal(emailprovider.ProviderTemplateVariableDriftReason))
		gomega.Expect(cond.Message).To(gomega.ContainSubstring(`"UserName" is declared on the EmailTemplate but not on the Resend template`))
		gomega.Expect(cond.Message).To(gomega.ContainSubstring(`"USER_NAME"`))
	})

	ginko.It("records a missing Resend template on the Email without falling back to the inline HTML", func() {
		fakeProv.GetTemplateErr = apierrors.NewNotFound(schema.GroupResource{Group: "resend", Resource: "templates"}, "user-welcome")

		res, err := controller.Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(res.RequeueAfter).To(gomega.Equal(time.Second))
		gomega.Expect(fakeProv.SendEmailCallCount).To(gomega.Equal(0))

		fetched := &notificationmiloapiscomv1alpha1.Email{}
		gomega.Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(gomega.Succeed())
		cond := meta.FindStatusCondition(fetched.Status.Conditions, notificationmiloapiscomv1alpha1.EmailDeliveredCondition)
		gomega.Expect(cond).NotTo(gomega.BeNil())
		gomega.Expect(cond.Reason).To(gomega.Equal(emailprovider.ProviderTemplateNotFoundReason))
	})

	ginko.It("counts every attempt to send an unpublished Resend template", func() {
		fakeProv.GetTemplateOutput.Published = false
		before := sendFailures("welcome-template", emailprovider.ProviderTemplateNotPublishedReason)
		totalBefore := totalSendFailures()

		for attempt := 1; attempt <= 2; attempt++ {
			_, err := controller.Reconcile(ctx, req)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(sendFailures("welcome-template", emailprovider.ProviderTemplateNotPublishedReason) - before).
				To(gomega.BeEquivalentTo(attempt))
		}
		gomega.Expect(totalSendFailures() - totalBefore).To(gomega.BeEquivalentTo(2))
	})

	ginko.It("counts no failure for a successful send", func() {
		totalBefore := totalSendFailures()

		_, err := controller.Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(fakeProv.SendEmailCallCount).To(gomega.Equal(1))
		gomega.Expect(totalSendFailures()).To(gomega.Equal(totalBefore))
	})

	ginko.It("records a javascript: url variable on the Email and sends nothing", func() {
		template := &notificationmiloapiscomv1alpha1.EmailTemplate{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "welcome-template"}, template)).To(gomega.Succeed())
		template.Spec.Variables = append(template.Spec.Variables, notificationmiloapiscomv1alpha1.TemplateVariable{
			Name: "Link", Required: true, Type: notificationmiloapiscomv1alpha1.EmailTemplateVariableTypeURL,
		})
		gomega.Expect(k8sClient.Update(ctx, template)).To(gomega.Succeed())
		email := &notificationmiloapiscomv1alpha1.Email{}
		gomega.Expect(k8sClient.Get(ctx, req.NamespacedName, email)).To(gomega.Succeed())
		email.Spec.Variables = append(email.Spec.Variables, notificationmiloapiscomv1alpha1.EmailVariable{Name: "Link", Value: "javascript:alert(1)"})
		gomega.Expect(k8sClient.Update(ctx, email)).To(gomega.Succeed())
		fakeProv.GetTemplateOutput.Variables = append(fakeProv.GetTemplateOutput.Variables, emailprovider.TemplateVariable{Key: "Link", Type: "string"})

		_, err := controller.Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(fakeProv.SendEmailCallCount).To(gomega.Equal(0))

		fetched := &notificationmiloapiscomv1alpha1.Email{}
		gomega.Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(gomega.Succeed())
		gomega.Expect(fetched.Status.ProviderID).To(gomega.BeEmpty())
		cond := meta.FindStatusCondition(fetched.Status.Conditions, notificationmiloapiscomv1alpha1.EmailDeliveredCondition)
		gomega.Expect(cond).NotTo(gomega.BeNil())
		gomega.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse))
		gomega.Expect(cond.Reason).To(gomega.Equal(emailprovider.ProviderTemplateInvalidVariableReason))
		gomega.Expect(cond.Message).To(gomega.ContainSubstring(`"Link"`))
	})

	ginko.It("uses the inline path once providerTemplateRef is removed", func() {
		template := &notificationmiloapiscomv1alpha1.EmailTemplate{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "welcome-template"}, template)).To(gomega.Succeed())
		template.Spec.ProviderTemplateRef = nil
		gomega.Expect(k8sClient.Update(ctx, template)).To(gomega.Succeed())

		_, err := controller.Reconcile(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(fakeProv.GetTemplateCallCount).To(gomega.Equal(0))
		gomega.Expect(fakeProv.SendEmailCallCount).To(gomega.Equal(1))
		gomega.Expect(fakeProv.LastSendEmailInput.Template).To(gomega.BeNil())
		gomega.Expect(fakeProv.LastSendEmailInput.HtmlBody).To(gomega.Equal("<p>Inline Ada</p>"))

		fetched := &notificationmiloapiscomv1alpha1.Email{}
		gomega.Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(gomega.Succeed())
		gomega.Expect(fetched.Status.HTMLBody).To(gomega.Equal("<p>Inline Ada</p>"))
		gomega.Expect(fetched.Status.Subject).To(gomega.Equal("Inline subject"))
	})
})
