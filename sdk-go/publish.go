// Publicar y crear los streams donde se publica.
// Contrato normativo: specification/03-delivery.md §6, 06-security.md §5, 02-naming.md §3.3

package flux

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// apiTimeout acota una petición a la API de JetStream sin plazo propio.
const apiTimeout = 5 * time.Second

// Códigos de `publish.outcomes`: un Publish que falla NO ha publicado, salvo PUBLISH_UNKNOWN.
const (
	CodeNotConnected   = "NOT_CONNECTED"
	CodePublishUnknown = "PUBLISH_UNKNOWN"
)

const (
	publishConnectWait = 5 * time.Second
	// La mitad de `duplicate_window`: dentro de ella el broker descarta la segunda copia; más allá, repetir podría
	// guardar dos.
	publishRepeatMax = 60 * time.Second
)

// ttlHeader es la cabecera con la que el broker hace cumplir la retención de cada mensaje.
const ttlHeader = "Nats-TTL"

// errCodeTTLDisabled es 10166: el stream no tiene `allow_msg_ttl` (A-260).
const errCodeTTLDisabled = 10166

// retentionSeconds es `publish.ttlHeader.byClassification`. Lo que no aparece dura lo que el stream.
var retentionSeconds = map[DataClassification]int{
	ClassificationConfidential: 604_800,
	ClassificationRestricted:   86_400,
}

// eventMsg es el mensaje de un evento (o de su copia en la DLQ) con la caducidad de su clasificación.
func eventMsg(subject string, payload []byte, class DataClassification) *nats.Msg {
	m := &nats.Msg{Subject: subject, Data: payload, Header: nats.Header{}}
	if s, ok := retentionSeconds[class]; ok {
		m.Header.Set(ttlHeader, strconv.Itoa(s))
	}
	return m
}

// ttlNotProvisioned traduce el 10166, o devuelve nil. Nunca se publica sin la cabecera: sería guardar 30 días lo que
// se prometió guardar 7.
func (b *Bus) ttlNotProvisioned(err error, stream string, class DataClassification) error {
	var api *jetstream.APIError
	if !errors.As(err, &api) || int(api.ErrorCode) != errCodeTTLDisabled {
		return nil
	}
	return newNotProvisioned(ResourceStream, stream, "", b.opts.Service, "$JS.API.STREAM.UPDATE."+stream, fmt.Sprintf(
		"el stream %q no admite caducidad por mensaje (`allow_msg_ttl`), y un mensaje `%s` debe borrarse a las %d h "+
			"(06-security.md §5). No se ha publicado. Actualízalo con `flux provision <services.json>`, con "+
			"credenciales de operación; no toca los mensajes que ya tiene.", stream, class, retentionSeconds[class]/3600), err)
}

// createStream crea un stream de eventos o de DLQ con `allow_msg_ttl`.
//
// Se hace con la petición cruda a la API: `jetstream.StreamConfig` de nats.go v1.37.0 no tiene ese campo, y subir de
// versión exigiría un Go más nuevo que el que soporta el SDK.
func (b *Bus) createStream(ctx context.Context, cfg jetstream.StreamConfig) error {
	raw, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return err
	}
	body["allow_msg_ttl"] = true
	if raw, err = json.Marshal(body); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, apiTimeout)
	defer cancel()
	m, err := b.nc.RequestWithContext(ctx, "$JS.API.STREAM.CREATE."+cfg.Name, raw)
	if err != nil {
		return err
	}
	var resp struct {
		Error *jetstream.APIError `json:"error"`
	}
	if err := json.Unmarshal(m.Data, &resp); err != nil {
		return fmt.Errorf("respuesta ilegible de la API de JetStream: %w", err)
	}
	if resp.Error != nil && resp.Error.ErrorCode != jetstream.JSErrCodeStreamNameInUse {
		return resp.Error
	}
	return nil
}

// connected informa de si hay conexión AHORA. Un Bus de prueba sin conexión cuenta como conectado.
func (b *Bus) connected() bool { return b.nc == nil || b.nc.Status() == nats.CONNECTED }

// waitConnected espera a que vuelva la conexión, hasta `limit`, el fin del ctx o el cierre del bus.
func (b *Bus) waitConnected(ctx context.Context, limit time.Time) bool {
	for !b.connected() && time.Now().Before(limit) {
		select {
		case <-ctx.Done():
			return false
		case <-b.closing:
			return b.connected()
		case <-time.After(25 * time.Millisecond):
		}
	}
	return b.connected()
}

func (b *Bus) connectWait() time.Duration {
	if b.tune.connectWait > 0 {
		return b.tune.connectWait
	}
	return publishConnectWait
}

func (b *Bus) repeatMax() time.Duration {
	if b.tune.repeatMax > 0 {
		return b.tune.repeatMax
	}
	return publishRepeatMax
}

func notConnected(subject string, cause error) error {
	return NewRetryableError(fmt.Sprintf("sin conexión con el broker: NO se ha publicado nada en %q. Se puede repetir "+
		"sin riesgo (03-delivery.md §6)", subject), WithCode(CodeNotConnected), WithCause(cause))
}

func publishUnknown(subject string, cause error) error {
	return NewRetryableError(fmt.Sprintf("la publicación en %q se quedó sin acuse: PUEDE haberse publicado o no. Para "+
		"poder repetirla sin crear un segundo hecho, publica con WithExternalKey y WithEventTime: el id será el mismo "+
		"(01-envelope.md §2.6.1)", subject), WithCode(CodePublishUnknown), WithCause(cause))
}

// Un stream lleno con `discard: new` llega con 503, pero no es «ahora no puedo»: no se ha guardado (A-295).
const errStreamFull jetstream.ErrorCode = 10077

// publishUntilKnown repite —con los mismos bytes y el mismo `Nats-Msg-Id`— hasta saber qué ha pasado (A-267).
//
// `ctx` viene de `guard`: una denegación lo cancela. La conexión no guarda nada mientras reconecta (ReconnectBufSize
// -1), así que lo que falla por estar desconectado no se ha enviado.
func (b *Bus) publishUntilKnown(ctx context.Context, m *nats.Msg, msgID string) error {
	start := time.Now()
	limit := start.Add(b.repeatMax())
	sent := false
	for i := 0; ; i++ {
		if !sent && ctx.Err() != nil {
			return notConnected(m.Subject, context.Cause(ctx))
		}
		actx, cancel := context.WithTimeout(ctx, min(apiTimeout, max(time.Until(limit), time.Millisecond)))
		_, err := b.js.PublishMsg(actx, m, jetstream.WithMsgID(msgID))
		cancel()
		var api *jetstream.APIError
		switch {
		case err == nil:
			return nil
		case deniedCause(ctx) != nil:
			return err
		case errors.As(err, &api) && (api.Code != 503 || api.ErrorCode == errStreamFull): // el broker contestó que NO lo guardó
			return err
		case errors.Is(err, nats.ErrMaxPayload), errors.Is(err, nats.ErrBadSubject):
			return err
		case errors.Is(err, nats.ErrReconnectBufExceeded), errors.Is(err, nats.ErrConnectionClosed):
			// No ha salido de aquí.
			if !sent && (errors.Is(err, nats.ErrConnectionClosed) || !b.waitConnected(ctx, start.Add(b.connectWait()))) {
				return notConnected(m.Subject, err)
			}
		case errors.Is(err, jetstream.ErrNoStreamResponse) && i == 0:
			// «Nadie contesta» a la primera es que ningún stream captura el subject. Después puede ser el broker todavía
			// arrancando: no dice nada del primero.
			return err
		default:
			if !sent {
				b.logf(slog.LevelWarn, "publicación en %q sin acuse (%v): se repite con el mismo id hasta que el broker conteste",
					m.Subject, err)
			}
			sent = true
		}
		wait := min(100*time.Millisecond<<min(i, 6), 5*time.Second) + time.Duration(rand.Int63n(int64(250*time.Millisecond)))
		select {
		case <-time.After(min(wait, max(time.Until(limit), 0))):
		case <-ctx.Done():
		case <-b.closing:
			if sent {
				return publishUnknown(m.Subject, err)
			}
		}
		if sent && (ctx.Err() != nil || !time.Now().Before(limit) || !b.waitConnected(ctx, limit)) {
			if deniedCause(ctx) != nil {
				return err
			}
			return publishUnknown(m.Subject, errors.Join(err, ctx.Err()))
		}
		if !sent && !time.Now().Before(start.Add(b.connectWait())) {
			return notConnected(m.Subject, err)
		}
	}
}
