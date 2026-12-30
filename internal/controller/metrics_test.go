package controller

import (
	gomega "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// The counter is global to the test binary, so compare values before and after.
func sendFailures(template, reason string) float64 {
	return testutil.ToFloat64(emailSendFailures.WithLabelValues(template, reason))
}

// totalSendFailures sums every series, so a test can tell that nothing else was
// counted. It reads the registry the manager's /metrics serves.
func totalSendFailures() float64 {
	families, err := metrics.Registry.Gather()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	total := 0.0
	for _, family := range families {
		if family.GetName() != "resend_provider_email_send_failures_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			total += metric.GetCounter().GetValue()
		}
	}
	return total
}
