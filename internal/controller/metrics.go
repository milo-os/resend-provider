package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// emailSendFailures has no recipient, Email or namespace label: those are
// unbounded, and a recipient is personal data.
var emailSendFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "resend_provider_email_send_failures_total",
	Help: "Failed attempts to send an Email, by EmailTemplate and Delivered condition reason. Each retry counts.",
}, []string{"template", "reason"})

func init() {
	metrics.Registry.MustRegister(emailSendFailures)
}
