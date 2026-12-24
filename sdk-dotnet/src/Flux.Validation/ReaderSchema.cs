// El esquema como lo lee quien puede recibir un MINOR posterior al suyo — specification/05-compatibility.md §2.

using System.Globalization;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Flux;

internal static partial class ReaderSchema
{
    private static readonly string[] Maps = ["properties", "patternProperties", "$defs", "definitions", "dependentSchemas"];
    private static readonly string[] Lists = ["allOf", "anyOf", "oneOf", "prefixItems"];

    private static readonly string[] Values =
    [
        "items", "contains", "not", "if", "then", "else", "propertyNames", "additionalProperties", "unevaluatedProperties",
        "unevaluatedItems",
    ];

    // `…/pedidos/pedido/creado/1.2.0.json` → el contrato con su mayor y su MINOR.PATCH.
    [GeneratedRegex(@"^(.+/[0-9]+)\.([0-9]{1,9})\.([0-9]{1,9})\.json$")]
    private static partial Regex Version();

    internal static (string Name, int Minor, int Patch)? Family(string dataschema) =>
        Version().Match(dataschema) is { Success: true } m
            ? (m.Groups[1].Value,
                int.Parse(m.Groups[2].Value, CultureInfo.InvariantCulture),
                int.Parse(m.Groups[3].Value, CultureInfo.InvariantCulture))
            : null;

    /// <summary>
    /// Acepta las propiedades que no conoce y, en un enum con <c>x-extensible-enum</c>, los valores que no conoce. Todo lo demás se
    /// exige igual.
    /// </summary>
    internal static string Derive(string schema)
    {
        var node = JsonNode.Parse(schema)!;
        Open(node);
        return node.ToJsonString();
    }

    // Se recorre por las palabras clave y no a ciegas: un campo de `data` puede llamarse `enum`.
    private static void Open(JsonNode? node)
    {
        if (node is not JsonObject s)
        {
            return;
        }

        foreach (var cerrada in new[] { "additionalProperties", "unevaluatedProperties" })
        {
            if (s[cerrada] is JsonValue v && v.TryGetValue<bool>(out var admite) && !admite)
            {
                s.Remove(cerrada);
            }
        }

        if (s["x-extensible-enum"] is JsonValue x && x.TryGetValue<bool>(out var abierto) && abierto)
        {
            s.Remove("enum");
        }

        foreach (var k in Maps)
        {
            if (s[k] is JsonObject mapa)
            {
                foreach (var (_, sub) in mapa)
                {
                    Open(sub);
                }
            }
        }

        foreach (var k in Lists)
        {
            if (s[k] is JsonArray lista)
            {
                foreach (var sub in lista)
                {
                    Open(sub);
                }
            }
        }

        foreach (var k in Values)
        {
            Open(s[k]);
        }
    }
}
