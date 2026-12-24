package flux

import "sync"

// tenantLabels es el MetricsSink del bus: quita el tenant de la etiqueta `consumer`.
//
// Cada tenant tiene su durable, pero cada tenant nuevo NO debe crear series nuevas
// — 08-observability.md §2.2. Los pendientes de los durables que comparten etiqueta se SUMAN:
// si no, cada uno pisaría el gauge de los demás.
type tenantLabels struct {
	MetricsSink
	user *userCode

	mu      sync.Mutex
	labels  map[string]string
	pending map[string]map[string]int // etiqueta → durable → pendientes
}

func newTenantLabels(sink MetricsSink, user *userCode) *tenantLabels {
	return &tenantLabels{MetricsSink: sink, user: user, labels: map[string]string{}, pending: map[string]map[string]int{}}
}

func (t *tenantLabels) set(durable, label string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.labels[durable] = label
}

func (t *tenantLabels) label(durable string) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.labelLocked(durable)
}

func (t *tenantLabels) labelLocked(durable string) string {
	if l, ok := t.labels[durable]; ok {
		return l
	}
	return durable
}

// bareSink devuelve el sumidero de la aplicación, sin el envoltorio: las interfaces opcionales
// (StateMetricsSink, RPCMetricsSink, NoMetrics) las implementa él y no este tipo.
func bareSink(m MetricsSink) MetricsSink {
	if t, ok := m.(*tenantLabels); ok {
		return t.MetricsSink
	}
	return m
}

// forget olvida los pendientes de una suscripción que se cierra.
func (t *tenantLabels) forget(durable string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.pending[t.labelLocked(durable)], durable)
}

func (t *tenantLabels) EventPublished(subject string, outcome PublishOutcome) {
	t.user.run("EventPublished", func() { t.MetricsSink.EventPublished(subject, outcome) })
}

func (t *tenantLabels) ConnectionState(state ConnState) {
	t.user.run("ConnectionState", func() { t.MetricsSink.ConnectionState(state) })
}

func (t *tenantLabels) EventConsumed(subject, durable string, outcome ConsumeOutcome) {
	t.user.run("EventConsumed", func() { t.MetricsSink.EventConsumed(subject, t.label(durable), outcome) })
}

func (t *tenantLabels) HandlerDuration(subject, durable string, seconds float64) {
	t.user.run("HandlerDuration", func() { t.MetricsSink.HandlerDuration(subject, t.label(durable), seconds) })
}

func (t *tenantLabels) EventDLQ(subject, durable string, reason DLQReason, code string) {
	t.user.run("EventDLQ", func() { t.MetricsSink.EventDLQ(subject, t.label(durable), reason, code) })
}

func (t *tenantLabels) EventRetried(subject, durable string, attempt int) {
	t.user.run("EventRetried", func() { t.MetricsSink.EventRetried(subject, t.label(durable), attempt) })
}

func (t *tenantLabels) ConsumerPending(subject, durable string, pending int) {
	t.mu.Lock()
	label := t.labelLocked(durable)
	if t.pending[label] == nil {
		t.pending[label] = map[string]int{}
	}
	t.pending[label][durable] = pending
	total := 0
	for _, n := range t.pending[label] {
		total += n
	}
	t.mu.Unlock()
	t.user.run("ConsumerPending", func() { t.MetricsSink.ConsumerPending(subject, label, total) })
}
