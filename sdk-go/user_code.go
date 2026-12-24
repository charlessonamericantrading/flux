package flux

import (
	"fmt"
	"log/slog"
	"sync"
)

// userCode llama al código del usuario mientras se resuelve un evento —métricas, avisos y reglas del clasificador— sin que decida qué
// pasa con ese evento: si entra en pánico, se dice en el log y el evento sigue su curso — 04-errors.md §3.2.
type userCode struct {
	logger *slog.Logger
	mu     sync.Mutex
	panics map[string]int
}

func (u *userCode) run(name string, f func()) {
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		u.mu.Lock()
		if u.panics == nil {
			u.panics = map[string]int{}
		}
		n := u.panics[name]
		u.panics[name]++
		u.mu.Unlock()
		// Una métrica rota falla en cada evento: el primer aviso basta, y uno de cada mil recuerda que sigue rota.
		if n%1000 == 0 && u.logger != nil {
			u.logger.Error(fmt.Sprintf("[flux] %s entró en pánico y se ignora (el evento sigue su curso): %v", name, r))
		}
	}()
	f()
}

// isolate devuelve las mismas opciones con los avisos y las reglas aislados. Las métricas las aísla tenantLabels.
func (u *userCode) isolate(opts ConnectOptions) ConnectOptions {
	if f := opts.OnPoison; f != nil {
		opts.OnPoison = func(i PoisonInfo) { u.run("OnPoison", func() { f(i) }) }
	}
	if f := opts.OnDLQ; f != nil {
		opts.OnDLQ = func(i DLQEventInfo) { u.run("OnDLQ", func() { f(i) }) }
	}
	rules := make([]Rule, len(opts.Classifier.Rules))
	for i, rule := range opts.Classifier.Rules {
		// Una regla que falla cede a la siguiente.
		rules[i] = func(err error) (c Classification, ok bool) {
			u.run(fmt.Sprintf("la regla %d del clasificador", i), func() { c, ok = rule(err) })
			return c, ok
		}
	}
	opts.Classifier.Rules = rules
	return opts
}

// Los sumideros opcionales de `state` y `rpc`, aislados.
type isolatedState struct {
	sink StateMetricsSink
	user *userCode
}

func (s isolatedState) StateWrite(contract, outcome string) {
	s.user.run("StateWrite", func() { s.sink.StateWrite(contract, outcome) })
}

type isolatedRPC struct {
	sink RPCMetricsSink
	user *userCode
}

func (s isolatedRPC) RPCClientRequest(operation, outcome string) {
	s.user.run("RPCClientRequest", func() { s.sink.RPCClientRequest(operation, outcome) })
}

func (s isolatedRPC) RPCServerRequest(operation, outcome string) {
	s.user.run("RPCServerRequest", func() { s.sink.RPCServerRequest(operation, outcome) })
}

func (s isolatedRPC) RPCDuration(operation, role string, seconds float64) {
	s.user.run("RPCDuration", func() { s.sink.RPCDuration(operation, role, seconds) })
}
