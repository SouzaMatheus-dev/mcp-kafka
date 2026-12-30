using System.Text.RegularExpressions;

namespace McpKafka.Services;

internal static partial class SensitiveDataRedactor
{
    public const string Marker = "[redigido]";

    public static string Redact(string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return value ?? string.Empty;
        }

        var text = value;
        text = Jwt().Replace(text, Marker);
        text = Bearer().Replace(text, "$1 " + Marker);
        text = SecretAssign().Replace(text, "$1=" + Marker);
        text = JsonSecretValue().Replace(text, "$1\"" + Marker + "\"");
        text = CpfPunct().Replace(text, "***.***.***-**");
        text = CnpjPunct().Replace(text, "**.***.***/****-**");
        text = Email().Replace(text, Marker);
        text = Phone().Replace(text, Marker);
        text = CardGrouped().Replace(text, Marker);
        return Digits().Replace(text, MaskDigits);
    }

    private static string MaskDigits(Match match)
    {
        var digits = match.Value;
        if (digits.Length == 11 && IsCpf(digits))
        {
            return "***.***.***-**";
        }

        if (digits.Length == 14 && IsCnpj(digits))
        {
            return "**.***.***/****-**";
        }

        if (digits.Length == 16 && IsLuhn(digits))
        {
            return Marker;
        }

        return digits;
    }

    private static bool IsCpf(string digits)
    {
        if (digits.Length != 11 || AllSame(digits))
        {
            return false;
        }

        return Check(digits, 9, 10) && Check(digits, 10, 11);
    }

    private static bool Check(string digits, int length, int weightStart)
    {
        var sum = 0;
        for (var i = 0; i < length; i++)
        {
            sum += (digits[i] - '0') * (weightStart - i);
        }

        var rest = sum % 11;
        var digit = rest < 2 ? 0 : 11 - rest;
        return digit == digits[length] - '0';
    }

    private static bool IsCnpj(string digits)
    {
        if (digits.Length != 14 || AllSame(digits))
        {
            return false;
        }

        return CheckWeights(digits, [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2], 12)
            && CheckWeights(digits, [6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2], 13);
    }

    private static bool CheckWeights(string digits, int[] weights, int length)
    {
        var sum = 0;
        for (var i = 0; i < length; i++)
        {
            sum += (digits[i] - '0') * weights[i];
        }

        var rest = sum % 11;
        var digit = rest < 2 ? 0 : 11 - rest;
        return digit == digits[length] - '0';
    }

    private static bool IsLuhn(string digits)
    {
        var sum = 0;
        var alternate = false;
        for (var i = digits.Length - 1; i >= 0; i--)
        {
            var n = digits[i] - '0';
            if (alternate)
            {
                n *= 2;
                if (n > 9)
                {
                    n -= 9;
                }
            }

            sum += n;
            alternate = !alternate;
        }

        return sum > 0 && sum % 10 == 0;
    }

    private static bool AllSame(string digits)
    {
        for (var i = 1; i < digits.Length; i++)
        {
            if (digits[i] != digits[0])
            {
                return false;
            }
        }

        return true;
    }

    [GeneratedRegex(@"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b")]
    private static partial Regex Jwt();

    [GeneratedRegex(@"(?i)\b(bearer)\s+[A-Za-z0-9\-._~+/]+=*")]
    private static partial Regex Bearer();

    [GeneratedRegex(@"(?i)\b(password|passwd|pwd|senha|token|secret|api[_-]?key|access[_-]?key|secret[_-]?key|connectionstring|client_secret)\b\s*[:=]\s*[^;\s,""']+")]
    private static partial Regex SecretAssign();

    [GeneratedRegex(@"(?i)(""(?:password|passwd|pwd|senha|token|secret|api[_-]?key|access[_-]?key|secret[_-]?key|connectionstring)""\s*:\s*)""[^""]*""")]
    private static partial Regex JsonSecretValue();

    [GeneratedRegex(@"\b\d{3}\.\d{3}\.\d{3}-\d{2}\b")]
    private static partial Regex CpfPunct();

    [GeneratedRegex(@"\b\d{2}\.\d{3}\.\d{3}/\d{4}-\d{2}\b")]
    private static partial Regex CnpjPunct();

    [GeneratedRegex(@"(?i)\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b")]
    private static partial Regex Email();

    [GeneratedRegex(@"(?:\+55\s?)?\([1-9]{2}\)\s*9?\d{4}-?\d{4}\b|(?:\+55\s)[1-9]{2}\s?9\d{8}\b|\b[1-9]{2}\s9\d{4}-\d{4}\b")]
    private static partial Regex Phone();

    [GeneratedRegex(@"\b(?:\d{4}[ -]){3}\d{4}\b")]
    private static partial Regex CardGrouped();

    [GeneratedRegex(@"\b(?:\d{16}|\d{14}|\d{11})\b")]
    private static partial Regex Digits();
}
