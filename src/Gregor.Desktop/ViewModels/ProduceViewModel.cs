using System.Text.Json;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;
using Gregor.Core;

namespace Gregor.Desktop.ViewModels;

/// <summary>
/// Produce a new message, or re-send one from the browser (prefilled). Two steps: edit → review & confirm.
/// Schema-Registry-encoded values (Avro etc.) are re-sent byte-for-byte; editing them is not supported in v1.
/// </summary>
public partial class ProduceViewModel : ObservableObject
{
    private readonly IMessageProducer _producer;
    private readonly ClusterConnection _connection;
    private byte[]? _rawValue;
    private byte[]? _originalSchemaBytes;
    private string? _originalSchemaText;
    private int? _schemaId;

    public ProduceViewModel(IMessageProducer producer, IMessageFilterFactory _, ClusterConnection connection, string topic)
    {
        _producer = producer;
        _connection = connection;
        _topic = topic;
    }

    public event Action<ProduceResult?>? CloseRequested;

    public string ClusterName => _connection.Name;
    public string ClusterAddress => _connection.BootstrapServers;

    [ObservableProperty] private string _title = "Produce message";
    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(ReviewCommand))] private string _topic;
    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(ReviewCommand))] private string _partitionText = "";
    [ObservableProperty] private string? _key;

    [ObservableProperty]
    [NotifyCanExecuteChangedFor(nameof(ReviewCommand))]
    private string? _value;
    partial void OnValueChanged(string? value) => ValueError = ValidateJson(value);

    [ObservableProperty] private string _headersText = "";

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(HasValueError))]
    [NotifyCanExecuteChangedFor(nameof(ReviewCommand))]
    private string? _valueError;
    public bool HasValueError => ValueError is not null;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsValueEditable), nameof(HasNote))]
    private string? _rawNote;
    public bool IsRawValue => _rawValue is not null;
    public bool HasNote => RawNote is not null;
    private bool IsSchemaEdited => _schemaId is not null && Value != _originalSchemaText;
    public bool IsValueEditable => _rawValue is null;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsEditing))]
    private bool _isReviewing;
    public bool IsEditing => !IsReviewing;

    [ObservableProperty] private string _reviewText = "";
    [ObservableProperty] private string? _error;
    [ObservableProperty] private bool _isSending;

    public void LoadFrom(KafkaMessage m)
    {
        Title = $"Re-send message · offset {m.Offset}";
        Topic = m.Topic;
        Key = m.Key.Format == PayloadFormat.Empty ? null : m.Key.Display;
        HeadersText = string.Join(Environment.NewLine, m.Headers.Select(h => $"{h.Key}: {h.Value}"));

        if (m.Value.Format is PayloadFormat.Avro or PayloadFormat.JsonSchema && m.Value.SchemaId is int id)
        {
            // Editable: changed JSON is re-encoded with the same registry schema; unchanged is sent byte-for-byte.
            _schemaId = id;
            _originalSchemaBytes = m.RawValue;
            Value = _originalSchemaText = m.Value.Display;
            RawNote = $"{(m.Value.Format == PayloadFormat.Avro ? "Avro" : "JSON Schema")} value (schema {id}). "
                    + "Edits are encoded with the same schema; if you don't change it, the original bytes are sent.";
        }
        else if (m.Value.Format is PayloadFormat.Protobuf or PayloadFormat.SchemaRegistry or PayloadFormat.Binary)
        {
            _rawValue = m.RawValue;
            Value = m.Value.Display;
            RawNote = m.Value.Format == PayloadFormat.Binary
                ? "Binary value: it will be re-sent byte-for-byte."
                : $"{m.Value.Format} value (schema {m.Value.SchemaId}): it will be re-sent byte-for-byte. Editing Protobuf values isn't supported.";
            ValueError = null;
        }
        else
        {
            Value = m.Value.Display;
        }
    }

    private static string? ValidateJson(string? value)
    {
        var t = value?.TrimStart();
        if (string.IsNullOrEmpty(t) || (t[0] != '{' && t[0] != '[')) return null;
        try { using var _ = JsonDocument.Parse(value!); return null; }
        catch (JsonException ex) { return $"Invalid JSON: {ex.Message.Split(" Path:")[0]}"; }
    }

    private int? Partition => int.TryParse(PartitionText, out var p) ? p : null;

    private bool CanReview() => !string.IsNullOrWhiteSpace(Topic) && !HasValueError
        && (string.IsNullOrWhiteSpace(PartitionText) || Partition is >= 0);

    [RelayCommand(CanExecute = nameof(CanReview))]
    private void Review()
    {
        var headers = ParseHeaders();
        ReviewText =
            $"Topic: {Topic}\n" +
            $"Partition: {(Partition is int p ? p.ToString() : "chosen by key")}\n" +
            $"Key: {(string.IsNullOrEmpty(Key) ? "(none)" : Key)}\n" +
            $"Headers: {(headers.Count == 0 ? "(none)" : string.Join(", ", headers.Select(h => $"{h.Key}={h.Value}")))}\n" +
            $"Value: {(IsRawValue ? $"{_rawValue!.Length:N0} bytes, unchanged"
                : _schemaId is int sid ? (IsSchemaEdited ? $"edited, encoded with schema {sid}" : $"unchanged, original bytes (schema {sid})")
                : $"{(Value ?? "").Length:N0} characters")}";
        IsReviewing = true;
    }

    [RelayCommand]
    private void Back() => IsReviewing = false;

    [RelayCommand]
    private async Task SendAsync()
    {
        IsSending = true;
        Error = null;
        try
        {
            var request = new ProduceRequest(_connection.Id, Topic.Trim(), string.IsNullOrEmpty(Key) ? null : Key,
                IsRawValue ? null : Value, ParseHeaders(), Partition)
            {
                RawValue = _rawValue ?? (_schemaId is not null && !IsSchemaEdited ? _originalSchemaBytes : null),
                ValueSchemaId = IsSchemaEdited ? _schemaId : null,
            };
            var result = await _producer.ProduceAsync(request);
            CloseRequested?.Invoke(result);
        }
        catch (FormatException ex)
        {
            Error = $"The value doesn't fit the schema: {ex.Message} Go back to fix it.";
        }
        catch (Exception ex)
        {
            Error = $"Send failed: {ex.Message}";
        }
        finally { IsSending = false; }
    }

    [RelayCommand]
    private void Cancel() => CloseRequested?.Invoke(null);

    private Dictionary<string, string> ParseHeaders()
        => HeadersText.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(l => l.Split(':', 2))
            .Where(p => p.Length == 2 && p[0].Trim().Length > 0)
            .GroupBy(p => p[0].Trim())
            .ToDictionary(g => g.Key, g => g.Last()[1].Trim());
}
