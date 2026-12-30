using McpKafka.Services;

namespace McpKafka.Tests;

public class RedactionAndMetadataTests
{
    [Fact]
    public void CorpoPadraoOmitePiiEIncluirCorpoMascara()
    {
        var capture = new MessageCapture();
        capture.Messages.Add(new KafkaMessage(
            1,
            9,
            "2026-10-14T12:00:00Z",
            "proc",
            "{\"ProcessoID\":\"PROC-1\",\"email\":\"ana@exemplo.local\",\"cpf\":\"529.982.247-25\",\"password\":\"segredo-sintetico\"}",
            "authorization=Bearer abc",
            "String"));

        var metadata = MessageText.FormatBusca("local", "topico", "PROC-1", "recentes", "LATEST", "BACKWARD", capture);
        var withBody = MessageText.FormatBusca("local", "topico", "PROC-1", "recentes", "LATEST", "BACKWARD", capture, incluirCorpo: true);

        Assert.Contains("incluir_corpo=false", metadata, StringComparison.Ordinal);
        Assert.DoesNotContain("ana@exemplo.local", metadata, StringComparison.Ordinal);
        Assert.DoesNotContain("529.982.247-25", metadata, StringComparison.Ordinal);
        Assert.DoesNotContain("segredo-sintetico", metadata, StringComparison.Ordinal);
        Assert.Contains("incluir_corpo=true", withBody, StringComparison.Ordinal);
        Assert.DoesNotContain("ana@exemplo.local", withBody, StringComparison.Ordinal);
        Assert.DoesNotContain("segredo-sintetico", withBody, StringComparison.Ordinal);
        Assert.Contains(SensitiveDataRedactor.Marker, withBody, StringComparison.Ordinal);
    }
}
