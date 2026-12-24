// Guardar un mensaje muerto sin perderlo.
// Contrato normativo: specification/04-errors.md §3 y §3.1

package flux

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
)

// tuning acorta los plazos del protocolo en las pruebas.
type tuning struct {
	dlqBudget  time.Duration
	maxDeliver int
	ackWait    time.Duration
	shutdown   time.Duration
	// connectWait y repeatMax son los de Publish.
	connectWait time.Duration
	repeatMax   time.Duration
}

func (b *Bus) maxDeliver() int {
	if b.tune.maxDeliver > 0 {
		return b.tune.maxDeliver
	}
	return DefaultMaxDeliver
}

func (b *Bus) dlqBudget() time.Duration {
	if b.tune.dlqBudget > 0 {
		return b.tune.dlqBudget
	}
	return dlqNotLastBudget
}

const (
	dlqRetryMin = 250 * time.Millisecond
	dlqRetryMax = 5 * time.Second
	// En una entrega que no es la última basta con esto: si la DLQ sigue sin contestar, el mensaje se reentrega.
	dlqNotLastBudget = 15 * time.Second
	// Lo que ocupan las cabeceras además del `Nats-Msg-Id`, que se mide aparte: el broker las cuenta dentro de su
	// `max_payload` (A-278).
	dlqHeaderRoom = 128
)

// storeInDLQ publica en la DLQ insistiendo, mientras el consumo mantiene vivo el mensaje con `WIP`. Devuelve si lo
// consiguió; sin eso NO hay `term()`.
//
// En la ÚLTIMA entrega JetStream no va a repetir: no confirmar y esperar es perder el evento (A-268). Ahí se insiste
// hasta conseguirlo o hasta que se cierre `stopped`.
func (b *Bus) storeInDLQ(stopped <-chan struct{}, que string, attempt int, store func(context.Context) error) bool {
	last := attempt >= b.maxDeliver()
	start := time.Now()
	wait := dlqRetryMin
	for i := 1; ; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), apiTimeout)
		err := store(ctx)
		cancel()
		if err == nil {
			if i > 1 {
				b.logf(slog.LevelWarn, "%s: guardado en la DLQ al intento %d.", que, i)
			}
			return true
		}
		giveUp := !last && time.Since(start) >= b.dlqBudget()
		select {
		case <-stopped:
			giveUp = true
		default:
		}
		if i == 1 || i%10 == 0 || giveUp {
			what := "El mensaje NO se termina; se reentregará."
			switch {
			case last && giveUp:
				what = "Era la ÚLTIMA entrega y el servicio se está parando: JetStream no lo repetirá. Recupéralo con " +
					"`flux dlq rescue`."
			case last:
				what = "Es la ÚLTIMA entrega y JetStream no lo repetirá: se sigue intentando, y este consumo no avanza " +
					"hasta conseguirlo."
			}
			b.logf(slog.LevelError, "no se pudo publicar en la DLQ %s (intento %d): %v. %s", que, i, err, what)
		}
		if giveUp {
			return false
		}
		select {
		case <-time.After(wait):
		case <-stopped:
		}
		wait = min(wait*2, dlqRetryMax)
	}
}

// publishDLQ: la copia de la DLQ caduca como el evento. 90 días de un dato que se prometió borrar a los 7 es la
// misma fuga.
func (b *Bus) publishDLQ(ctx context.Context, subject, dlqSubject, stream string, payload []byte,
	class DataClassification, msgID string) error {
	gctx, done := b.guard(ctx, dlqSubject)
	defer done()
	_, err := b.js.PublishMsg(gctx, eventMsg(dlqSubject, payload, class), jetstream.WithMsgID(msgID))
	if err == nil {
		return nil
	}
	if np := b.ttlNotProvisioned(err, stream, class); np != nil {
		return np
	}
	return denied(gctx, err)
}

// fitDLQEvent quita el `data` de un evento que con sus extensiones `dlq*` ya no cabe en el broker, y deja la referencia
// al original. Publish deja sitio para ellas: solo ocurre con un productor que no lo hace.
func fitDLQEvent(e Event, limit int, stream string, seq uint64) Event {
	if len(appendEvent(nil, e)) <= limit {
		return e
	}
	ref, _ := json.Marshal(struct {
		Omitido string `json:"omitido"`
		Stream  string `json:"stream"`
		Seq     uint64 `json:"seq"`
		Bytes   int    `json:"bytes"`
	}{"data", stream, seq, len(e.Data)})
	e.Data = ref
	return e
}

func (b *Bus) dlqLimit(msgID string) int {
	limit := MaxMessageBytes
	if b.nc != nil {
		if p := int(b.nc.MaxPayload()); p > 0 && p < limit {
			limit = p
		}
	}
	return limit - dlqHeaderRoom - len(msgID)
}

// sendToDLQ publica el CloudEvent original íntegro más las extensiones dlq*. El `Nats-Msg-Id` lleva la secuencia: sin
// ella, un evento reproducido que vuelve a fallar en menos de 2 minutos se descarta por duplicado del primero.
func (b *Bus) sendToDLQ(ctx context.Context, subject string, event Event, seq uint64, info DLQInfo) error {
	p, err := ParseSubject(subject)
	if err != nil {
		return err
	}
	msgID := fmt.Sprintf("dlq-%s-%s-%d", event.ID, info.Consumer, seq)
	payload, err := Serialize(fitDLQEvent(ToDLQEvent(event, info), b.dlqLimit(msgID), StreamName(p.Domain), seq))
	if err != nil {
		return err
	}
	return b.publishDLQ(ctx, subject, DLQSubject(subject), DLQStreamName(p.Domain), payload, event.DataClassification, msgID)
}

// sendRawToDLQ guarda un mensaje ininterpretable.
//
// Un POISON no tiene CloudEvent que preservar, así que se envuelve el cuerpo crudo en
// un envelope sintético del dominio `system`. Es la única excepción a la regla de "el
// mensaje de DLQ es el original íntegro": no había original que preservar.
func (b *Bus) sendRawToDLQ(ctx context.Context, subject string, raw []byte, seq uint64, attempts int, consumer, errText string) error {
	p, err := ParseSubject(subject)
	if err != nil {
		return err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return err
	}
	eventID := id.String()
	now := FormatTime(time.Now())

	// El base64 se recorta para que el envelope quepa en 1 MiB con margen para el
	// resto de atributos.
	encoded := base64.StdEncoding.EncodeToString(raw)
	if len(encoded) > 700_000 {
		encoded = encoded[:700_000]
	}
	data, err := marshalNoHTMLEscape(map[string]any{
		"originalSubject": subject,
		"rawBase64":       encoded,
		"rawBytes":        len(raw),
	})
	if err != nil {
		return err
	}

	envelope := Event{
		SpecVersion:     SpecVersion,
		ID:              eventID,
		Source:          b.source,
		Type:            "com.flux.system.poison.capturado.v1",
		Time:            now,
		DataContentType: DataContentType,
		DataSchema:      "https://schemas.internal/system/poison/capturado/1.0.0.json",
		CorrelationID:   eventID,
		TenantID:        "system",
		ProducerVersion: b.opts.Version,
		// Lleva el cuerpo entero: hereda lo que diga de sí mismo, y si no se lee puede ser cualquier cosa, también PII.
		DataClassification: declaredClassification(raw),
		DLQReason:          DLQReasonPoison,
		DLQAttempts:        attempts,
		DLQConsumer:        consumer,
		DLQError:           truncateUTF8Bytes(errText, 1024),
		DLQTime:            now,
		Data:               data,
	}
	payload, err := Serialize(envelope)
	if err != nil {
		return err
	}
	// El `id` es nuevo en cada intento: la identidad del mensaje es su secuencia.
	return b.publishDLQ(ctx, subject, DLQSubject(subject), DLQStreamName(p.Domain), payload, envelope.DataClassification,
		fmt.Sprintf("poison-%s-%s-%d", StreamName(p.Domain), consumer, seq))
}

// declaredClassification es la clasificación que declara un cuerpo ilegible como evento, o `confidential`.
func declaredClassification(raw []byte) DataClassification {
	var body struct {
		C DataClassification `json:"dataclassification"`
	}
	if json.Unmarshal(raw, &body) == nil && body.C.IsValid() {
		return body.C
	}
	return ClassificationConfidential
}
