// El modo lector: quien valida al LEER no puede mandar a la DLQ un MINOR compatible que aún no tiene en su bundle.
// Contrato normativo: specification/05-compatibility.md §2 (`compatibility.readerMode` de protocol.json)

package flux

import (
	"regexp"
	"strconv"
)

var schemaFamilyPattern = regexp.MustCompile(`^(.+/[0-9]+)\.([0-9]+)\.([0-9]+)\.json$`)

// schemaFamily: `…/pedidos/pedido/creado/1.2.0.json` → el contrato con su mayor (`…/creado/1`), MINOR y PATCH.
func schemaFamily(uri string) (family string, minor, patch int, ok bool) {
	m := schemaFamilyPattern.FindStringSubmatch(uri)
	if m == nil {
		return "", 0, 0, false
	}
	minor, _ = strconv.Atoi(m[2])
	patch, _ = strconv.Atoi(m[3])
	return m[1], minor, patch, true
}

func sameSchemaFamily(a, b string) bool {
	fa, _, _, ok := schemaFamily(a)
	fb, _, _, _ := schemaFamily(b)
	return ok && fa == fb
}

// latestByFamily: de cada contrato y mayor, su versión más alta del bundle.
func latestByFamily(uris []string) map[string]string {
	type version struct {
		uri          string
		minor, patch int
	}
	best := map[string]version{}
	for _, uri := range uris {
		f, minor, patch, ok := schemaFamily(uri)
		if !ok {
			continue
		}
		if b, hay := best[f]; !hay || minor > b.minor || (minor == b.minor && patch > b.patch) {
			best[f] = version{uri, minor, patch}
		}
	}
	out := make(map[string]string, len(best))
	for f, v := range best {
		out[f] = v.uri
	}
	return out
}

// readerSchema es el mismo esquema como lo lee quien puede recibir un MINOR posterior: acepta las propiedades que no
// conoce y, en un enum con `x-extensible-enum`, los valores que no conoce. Recorre el esquema por sus palabras clave y
// no a ciegas: un campo de `data` puede llamarse `enum`.
func readerSchema(schema any) any {
	src, ok := schema.(map[string]any)
	if !ok {
		return schema
	}
	s := make(map[string]any, len(src))
	for k, v := range src {
		s[k] = v
	}
	for _, k := range []string{"additionalProperties", "unevaluatedProperties"} {
		if s[k] == false {
			delete(s, k)
		}
	}
	if s["x-extensible-enum"] == true {
		delete(s, "enum")
	}
	for _, k := range []string{"properties", "patternProperties", "$defs", "definitions", "dependentSchemas"} {
		if m, ok := s[k].(map[string]any); ok {
			out := make(map[string]any, len(m))
			for name, sub := range m {
				out[name] = readerSchema(sub)
			}
			s[k] = out
		}
	}
	for _, k := range []string{"allOf", "anyOf", "oneOf", "prefixItems", "items", "contains", "not", "if", "then", "else",
		"propertyNames", "additionalProperties", "unevaluatedProperties", "unevaluatedItems"} {
		switch v := s[k].(type) {
		case []any:
			out := make([]any, len(v))
			for i, sub := range v {
				out[i] = readerSchema(sub)
			}
			s[k] = out
		case map[string]any:
			s[k] = readerSchema(v)
		}
	}
	return s
}
