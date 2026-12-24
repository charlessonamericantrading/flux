package flux

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// ─── H. Modo lector ──────────────────────────────────────────────────────────

func esquemas(t *testing.T) *SchemaBundle {
	t.Helper()
	b, err := LoadSchemaBundle("../schemas/bundle.json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// minorNuevo publica en el bundle un `1.1.0` del esquema `uri`, con el campo opcional `nuevo`, y devuelve su URI.
func minorNuevo(t *testing.T, b *SchemaBundle, uri string) string {
	t.Helper()
	var s map[string]any
	if err := json.Unmarshal(b.Schemas[uri], &s); err != nil {
		t.Fatal(err)
	}
	next := strings.Replace(uri, "/1.0.0.json", "/1.1.0.json", 1)
	s["$id"] = next
	s["properties"].(map[string]any)["nuevo"] = map[string]any{"type": "string"}
	raw, _ := json.Marshal(s)
	b.Schemas[next] = raw
	return next
}

func TestH_LoQueElModoLectorRelajaYLoQueNo(t *testing.T) {
	b := esquemas(t)
	uri := b.Subjects[subjPedido]
	v, err := newSchemaValidator(ValidationOptions{Mode: ValidationStrict, Bundle: b}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const base = `"pedidoId":"ped-123","clienteId":"cli-123","aggregateVersion":1,"totalCents":1,"moneda":"EUR"`
	const linea = `"sku":"a","cantidad":1,"precioUnitarioCents":1`
	bueno := `{` + base + `,"canal":"quiosco","nuevo":1,"lineas":[{` + linea + `,"nuevo":2}]}`
	ev := Event{DataSchema: strings.Replace(uri, "1.0.0", "1.7.0", 1), Data: []byte(bueno)}
	if err := v.checkRead(ev, subjPedido); err != nil {
		t.Errorf("un MINOR posterior compatible se rechaza: %v", err)
	}
	var snf *SchemaNotFoundError
	if err := v.check(ev, subjPedido); !errors.As(err, &snf) {
		t.Errorf("al escribir no hay modo lector: %v", err)
	}
	ev.DataSchema = strings.Replace(uri, "1.0.0", "2.0.0", 1)
	if err := v.checkRead(ev, subjPedido); !errors.As(err, &snf) {
		t.Errorf("otro mayor: %v", err)
	}
	ev.DataSchema = uri // el exacto está en el bundle: tal cual
	if err := v.checkRead(ev, subjPedido); err == nil {
		t.Error("con su propio esquema en el bundle se valida a la letra")
	}
	ev.DataSchema = strings.Replace(uri, "1.0.0", "1.1.0", 1)
	for _, malo := range []string{
		`{` + base + `,"canal":7,"lineas":[{` + linea + `}]}`, // el tipo del enum se exige
		`{` + base + `,"lineas":[]}`,
		`{` + base + `}`,
	} {
		ev.Data = []byte(malo)
		if err := v.checkRead(ev, subjPedido); err == nil {
			t.Errorf("el modo lector aceptó %s", malo)
		}
	}
}

func TestH_UnMinorNuevoSeLeeComoEventoEstadoYRespuesta(t *testing.T) {
	env := startEnv(t, envOptions{})
	viejo := esquemas(t)
	nuevo := esquemas(t)
	nuevo.Subjects[subjPedido] = minorNuevo(t, nuevo, nuevo.Subjects[subjPedido])
	nuevo.State[contratoCli] = minorNuevo(t, nuevo, nuevo.State[contratoCli])
	op := nuevo.RPC[opCalcular]
	op.Reply = minorNuevo(t, nuevo, op.Reply)
	nuevo.RPC[opCalcular] = op
	con := func(b *SchemaBundle) func(*ConnectOptions) {
		return func(o *ConnectOptions) {
			o.SchemaBaseURL = ""
			o.Validation = ValidationOptions{Mode: ValidationStrict, Bundle: b, OnConsume: true}
		}
	}
	ctx := ctxT(t, 60*time.Second)

	// Respuesta
	crm, _, _ := env.connectAs("crm-api", con(nuevo))
	responde(t, crm, opCalcular, func(context.Context, RPCRequest) (any, error) {
		r := respuestaCalcular()
		r["nuevo"] = "x"
		return r, nil
	})
	caller, _, _ := env.connectAs("pedidos-api", con(viejo))
	if _, err := caller.Request(ctx, opCalcular, peticionCalcular()); err != nil {
		t.Errorf("respuesta con un MINOR nuevo: %v", err)
	}

	// Evento
	productor, _, _ := env.connectAs("pedidos-api", con(nuevo))
	consumidor, _, _ := env.connectAs("facturacion-api", con(viejo))
	var ok atomic.Int32
	suscribe(t, consumidor, cuenta(&ok))
	datos := map[string]any{"pedidoId": "ped-123", "clienteId": "cli-123", "aggregateVersion": 1, "totalCents": 1, "moneda": "EUR",
		"nuevo": "x", "lineas": []any{map[string]any{"sku": "a", "cantidad": 1, "precioUnitarioCents": 1}}}
	if _, err := productor.Publish(ctx, subjPedido, datos); err != nil {
		t.Fatal(err)
	}
	esperaHasta(t, 10*time.Second, "el evento", func() bool { return ok.Load() == 1 })

	// Estado, por watch y por get
	dueno, _, _ := env.connectAs("crm-api", con(nuevo))
	lector, _, _ := env.connectAs("tienda-web", con(viejo))
	var vistas atomic.Int32
	observa(t, lector, func(context.Context, StateEntry, StateDelivery) error { vistas.Add(1); return nil })
	if _, err := dueno.State().Put(ctx, contratoCli, "cli-1", map[string]any{"clienteId": "cli-1", "nombre": "n", "email": "a@b.es",
		"aggregateVersion": 1, "nuevo": "x"}); err != nil {
		t.Fatal(err)
	}
	esperaHasta(t, 10*time.Second, "la entrada", func() bool { return vistas.Load() == 1 })
	if _, found, err := lector.State().Get(ctx, contratoCli, "cli-1"); err != nil || !found {
		t.Errorf("get con un MINOR nuevo: %v %v", found, err)
	}
}
