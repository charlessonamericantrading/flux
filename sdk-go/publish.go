// Publicar y crear los streams donde se publica.
// Contrato normativo: specification/03-delivery.md §6, 06-security.md §5, 02-naming.md §3.3

package flux

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// apiTimeout acota una petición a la API de JetStream sin plazo propio.
const apiTimeout = 5 * time.Second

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
