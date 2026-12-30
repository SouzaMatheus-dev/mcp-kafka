using System.Text.Json;

namespace McpKafka.Services;

internal static class ProcessoIdMatcher
{
    private static readonly string[] FieldNames =
    [
        "ProcessoId",
        "ProcessoID",
        "processo_id",
        "processoId",
        "processoID",
    ];

    public static bool Matches(KafkaMessage message, string processoId)
    {
        if (string.IsNullOrWhiteSpace(processoId))
        {
            return true;
        }

        var expected = processoId.Trim();
        if (EqualsExact(message.Key, expected) || HeaderEquals(message.Headers, expected))
        {
            return true;
        }

        if (TryReadJsonField(message.Content, expected))
        {
            return true;
        }

        return FallbackFieldEquals(message.Content, expected);
    }

    private static bool TryReadJsonField(string content, string expected)
    {
        var text = content.Trim();
        if (text.Length == 0 || (text[0] != '{' && text[0] != '['))
        {
            return false;
        }

        try
        {
            using var doc = JsonDocument.Parse(text);
            return FindField(doc.RootElement, expected);
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static bool FindField(JsonElement element, string expected)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                foreach (var property in element.EnumerateObject())
                {
                    if (FieldNames.Any(name => property.Name.Equals(name, StringComparison.OrdinalIgnoreCase)) &&
                        EqualsExact(ReadScalar(property.Value), expected))
                    {
                        return true;
                    }

                    if (FindField(property.Value, expected))
                    {
                        return true;
                    }
                }

                return false;
            case JsonValueKind.Array:
                foreach (var item in element.EnumerateArray())
                {
                    if (FindField(item, expected))
                    {
                        return true;
                    }
                }

                return false;
            default:
                return false;
        }
    }

    private static bool HeaderEquals(string headers, string expected)
    {
        if (string.IsNullOrWhiteSpace(headers))
        {
            return false;
        }

        foreach (var part in headers.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries))
        {
            var eq = part.IndexOf('=');
            if (eq <= 0)
            {
                continue;
            }

            var name = part[..eq];
            var value = part[(eq + 1)..];
            if (FieldNames.Any(field => name.Equals(field, StringComparison.OrdinalIgnoreCase)) &&
                EqualsExact(value, expected))
            {
                return true;
            }
        }

        return false;
    }

    private static bool FallbackFieldEquals(string content, string expected)
    {
        foreach (var name in FieldNames)
        {
            var token = name + "=" + expected;
            if (ContainsBounded(content, token))
            {
                return true;
            }

            var json = "\"" + name + "\":\"" + expected + "\"";
            if (content.Contains(json, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool ContainsBounded(string content, string token)
    {
        var index = content.IndexOf(token, StringComparison.OrdinalIgnoreCase);
        if (index < 0)
        {
            return false;
        }

        var after = index + token.Length;
        return after == content.Length || !char.IsLetterOrDigit(content[after]);
    }

    private static string ReadScalar(JsonElement value) =>
        value.ValueKind switch
        {
            JsonValueKind.String => value.GetString() ?? "",
            JsonValueKind.Number => value.ToString(),
            JsonValueKind.True => "true",
            JsonValueKind.False => "false",
            _ => "",
        };

    private static bool EqualsExact(string? actual, string expected) =>
        !string.IsNullOrEmpty(actual) && actual.Equals(expected, StringComparison.Ordinal);
}
