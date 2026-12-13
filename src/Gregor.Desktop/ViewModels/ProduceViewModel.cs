using System.Text;
using System.Text.Json;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;
using Gregor.Core;

namespace Gregor.Desktop.ViewModels;

/// <summary>
/// Produce a new message, or re-send one from the browser (prefilled). Two steps: edit → review & confirm.
/// On a re-send, whatever isn't edited (key, value, headers) is sent as the original bytes. An edited Avro or JSON Schema
/// value is encoded with the same registry schema; Protobuf, binary and values too long to show can't be edited.
/// </summary>
public partial class ProduceViewModel : ObservableObject
{
    private readonly IMessageProducer _producer;
    private readonly ClusterConnection _connection;
    private byte[]? _rawValue;
    private int? _schemaId;
    private Original? _original;

    /// <summary>What a re-sent message showed when it was opened, and the bytes to send for each part left as it was.</summary>
    private sealed record Original(string? Key, byte[]? KeyBytes, string? Value, byte[]? ValueBytes, string HeadersText, IReadOnlyList<MessageHeader> Headers);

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
    partial void OnValueChanged(string? value)
    {
        // A schema value must be JSON. Plain text only gets a warning: "[INFO] started" is a fine message.
        var problem = ValidateJson(value, strict: _schemaId is not null);
        ValueError = _schemaId is not null ? problem : null;
        ValueWarning = _schemaId is null && problem is not null ? $"{problem.TrimEnd('.')}. It will be sent as plain text." : null;
    }

    [ObservableProperty] private string _headersText = "";

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(HasValueError))]
    [NotifyCanExecuteChangedFor(nameof(ReviewCommand))]
    private string? _valueError;
    public bool HasValueError => ValueError is not null;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(HasValueWarning))]
    private string? _valueWarning;
    public bool HasValueWarning => ValueWarning is not null;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsValueEditable), nameof(HasNote))]
    private string? _rawNote;
    public bool IsRawValue => _rawValue is not null;
    public bool HasNote => RawNote is not null;
    private bool IsKeyUnchanged => _original is not null && Key == _original.Key;
    private bool IsValueUnchanged => _original is not null && Value == _original.Value;
    private bool AreHeadersUnchanged => _original is not null && HeadersText == _original.HeadersText;
    public bool IsValueEditable => _rawValue is null;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsEditing))]
    private bool _isReviewing;
    public bool IsEditing => !IsReviewing;

    [ObservableProperty] private string _reviewText = "";
    [ObservableProperty] private string? _error;

    // Leaving the review or the dialog while a send is under way would report a message that does get written as cancelled.
    [ObservableProperty]
    [NotifyCanExecuteChangedFor(nameof(BackCommand), nameof(CancelCommand))]
    private bool _isSending;

    public void LoadFrom(KafkaMessage m)
    {
        Title = $"Re-send message · offset {m.Offset}";
        Topic = m.Topic;
        // The key box is one line: show JSON keys compact, as the grid does.
        Key = m.Key.Format is PayloadFormat.Empty or PayloadFormat.Null ? null : m.Key.Text;
        var headers = m.RawHeaders ?? m.Headers.Select(h => new MessageHeader(h.Key, Encoding.UTF8.GetBytes(h.Value))).ToList();
        HeadersText = string.Join(Environment.NewLine, headers.Select(h => $"{h.Key}: {(h.Value is null ? "" : Encoding.UTF8.GetString(h.Value))}"));

        if (m.Value.Format is PayloadFormat.Avro or PayloadFormat.JsonSchema && m.Value.SchemaId is int id)
        {
            // Editable: changed JSON is re-encoded with the same registry schema; unchanged is sent byte-for-byte.
            _schemaId = id;
            Value = m.Value.Display;
            RawNote = $"{(m.Value.Format == PayloadFormat.Avro ? "Avro" : "JSON Schema")} value (schema {id}). "
                    + "Edits are encoded with the same schema; if you don't change it, the original bytes are sent.";
        }
        else if (m.Value.Format is PayloadFormat.Protobuf or PayloadFormat.SchemaRegistry or PayloadFormat.Binary
                 || m.Value.Format == PayloadFormat.Text && m.RawValue is not null)
        {
            _rawValue = m.RawValue;
            Value = m.Value.Display;
            RawNote = m.Value.Format switch
            {
                PayloadFormat.Binary => "Binary value: it will be re-sent byte-for-byte.",
                PayloadFormat.Text => $"Only the start of this {m.RawValue!.Length:N0}-byte value is shown: it will be re-sent byte-for-byte.",
                _ => $"{m.Value.Format} value (schema {m.Value.SchemaId}): it will be re-sent byte-for-byte. Editing Protobuf values isn't supported.",
            };
            ValueError = ValueWarning = null;
        }
        else
        {
            Value = m.Value.Display;
        }

        // A missing key or value (a null value is a tombstone) is sent missing again, an empty one empty.
        _original = new Original(Key, m.Key.Format == PayloadFormat.Null ? null : m.RawKey ?? Encoding.UTF8.GetBytes(m.Key.Text),
            Value, m.Value.Format == PayloadFormat.Null ? null : m.RawValue ?? Encoding.UTF8.GetBytes(m.Value.Text), HeadersText, headers);
    }

    /// <summary>Why the value isn't valid JSON, if it looks like JSON (or, when <paramref name="strict"/>, in any case).</summary>
    private static string? ValidateJson(string? value, bool strict)
    {
        var t = value?.TrimStart();
        if (!strict && (string.IsNullOrEmpty(t) || (t[0] != '{' && t[0] != '['))) return null;
        if (string.IsNullOrEmpty(t)) return "Enter the value as JSON";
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
            $"Key: {(string.IsNullOrEmpty(Key) ? "(none)" : Key)}{(IsKeyUnchanged && Key is not null ? " (original bytes)" : "")}\n" +
            $"Headers: {(headers.Count == 0 ? "(none)" : string.Join(", ", headers.Select(h => $"{h.Key}={h.Value}")))}{(AreHeadersUnchanged && headers.Count > 0 ? " (original bytes)" : "")}\n" +
            $"Value: {(IsRawValue ? $"{_rawValue!.Length:N0} bytes, unchanged"
                : IsValueUnchanged && _original!.ValueBytes is null ? "unchanged: none (a tombstone)"
                : IsValueUnchanged ? $"unchanged, original bytes ({_original!.ValueBytes!.Length:N0} bytes{(_schemaId is int id ? $", schema {id}" : "")})"
                : _schemaId is int sid ? $"edited, encoded with schema {sid}"
                : string.IsNullOrEmpty(Value) ? "empty (0 bytes)"
                : $"{Value.Length:N0} characters{(HasValueWarning ? ", not valid JSON: sent as plain text" : "")}")}";
        IsReviewing = true;
    }

    [RelayCommand(CanExecute = nameof(IsIdle))]
    private void Back() => IsReviewing = false;

    private bool IsIdle() => !IsSending;

    [RelayCommand]
    private async Task SendAsync()
    {
        IsSending = true;
        Error = null;
        try
        {
            var request = new ProduceRequest(_connection.Id, Topic.Trim(), string.IsNullOrEmpty(Key) ? null : Key,
                // Only an unchanged tombstone is sent without a value: a value box left empty is an empty value, since a
                // missing one would delete the key on a compacted topic.
                IsRawValue || (IsValueUnchanged && _original!.ValueBytes is null) ? null : Value ?? "", null, Partition)
            {
                RawKey = IsKeyUnchanged ? _original!.KeyBytes : null,
                RawValue = _rawValue ?? (IsValueUnchanged ? _original!.ValueBytes : null),
                ValueSchemaId = !IsValueUnchanged ? _schemaId : null,
                RawHeaders = AreHeadersUnchanged ? _original!.Headers
                    : ParseHeaders().Select(h => new MessageHeader(h.Key, Encoding.UTF8.GetBytes(h.Value))).ToList(),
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

    [RelayCommand(CanExecute = nameof(IsIdle))]
    private void Cancel() => CloseRequested?.Invoke(null);

    /// <summary>One header per "key: value" line, in order. A key may repeat, as Kafka allows.</summary>
    private List<(string Key, string Value)> ParseHeaders()
        => HeadersText.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(l => l.Split(':', 2))
            .Where(p => p.Length == 2 && p[0].Trim().Length > 0)
            .Select(p => (p[0].Trim(), p[1].Trim()))
            .ToList();
}
