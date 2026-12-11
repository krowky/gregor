using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;
using Gregor.Core;

namespace Gregor.Desktop.ViewModels;

public partial class ConnectionEditorViewModel(IClusterService clusters) : ObservableObject
{
    private Guid _id = Guid.NewGuid();

    public event Action<ClusterConnection?>? CloseRequested;

    public IReadOnlyList<SecurityProtocolKind> SecurityProtocols { get; } = Enum.GetValues<SecurityProtocolKind>();
    public IReadOnlyList<SaslMechanismKind> SaslMechanisms { get; } = Enum.GetValues<SaslMechanismKind>();

    [ObservableProperty] private string _title = "Add connection";
    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(SaveCommand), nameof(TestCommand))] private string _name = "";
    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(SaveCommand), nameof(TestCommand))] private string _bootstrapServers = "";

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(UsesSasl))]
    private SecurityProtocolKind _securityProtocol = SecurityProtocolKind.Plaintext;
    public bool UsesSasl => SecurityProtocol is SecurityProtocolKind.SaslPlaintext or SecurityProtocolKind.SaslSsl;

    [ObservableProperty] private SaslMechanismKind _saslMechanism = SaslMechanismKind.Plain;
    [ObservableProperty] private string? _saslUsername;
    [ObservableProperty] private string? _saslPassword;

    [ObservableProperty] private string? _schemaRegistryUrl;
    [ObservableProperty] private string? _schemaRegistryUsername;
    [ObservableProperty] private string? _schemaRegistryPassword;

    [ObservableProperty] private string? _testResult;
    [ObservableProperty] private bool _testSucceeded;
    [ObservableProperty] private bool _isTesting;

    public void Load(ClusterConnection? existing)
    {
        if (existing is null) return;
        Title = "Edit connection";
        _id = existing.Id;
        Name = existing.Name;
        BootstrapServers = existing.BootstrapServers;
        SecurityProtocol = existing.SecurityProtocol;
        SaslMechanism = existing.SaslMechanism ?? SaslMechanismKind.Plain;
        SaslUsername = existing.SaslUsername;
        SaslPassword = existing.SaslPassword;
        SchemaRegistryUrl = existing.SchemaRegistryUrl;
        SchemaRegistryUsername = existing.SchemaRegistryUsername;
        SchemaRegistryPassword = existing.SchemaRegistryPassword;
    }

    private bool IsValid() => !string.IsNullOrWhiteSpace(Name) && !string.IsNullOrWhiteSpace(BootstrapServers);

    public ClusterConnection Build() => new()
    {
        Id = _id,
        Name = Name.Trim(),
        BootstrapServers = BootstrapServers.Trim(),
        SecurityProtocol = SecurityProtocol,
        SaslMechanism = UsesSasl ? SaslMechanism : null,
        SaslUsername = UsesSasl ? SaslUsername : null,
        SaslPassword = UsesSasl ? SaslPassword : null,
        SchemaRegistryUrl = string.IsNullOrWhiteSpace(SchemaRegistryUrl) ? null : SchemaRegistryUrl.Trim(),
        SchemaRegistryUsername = string.IsNullOrWhiteSpace(SchemaRegistryUsername) ? null : SchemaRegistryUsername,
        SchemaRegistryPassword = string.IsNullOrWhiteSpace(SchemaRegistryPassword) ? null : SchemaRegistryPassword,
    };

    [RelayCommand(CanExecute = nameof(IsValid))]
    private async Task TestAsync()
    {
        IsTesting = true;
        TestResult = "Connecting…";
        try
        {
            var brokers = await clusters.TestConnectionAsync(Build());
            TestSucceeded = true;
            TestResult = $"Connected · {brokers} broker{(brokers == 1 ? "" : "s")}";
        }
        catch (Exception ex)
        {
            TestSucceeded = false;
            TestResult = $"Couldn't connect: {ex.Message}";
        }
        finally { IsTesting = false; }
    }

    [RelayCommand(CanExecute = nameof(IsValid))]
    private void Save() => CloseRequested?.Invoke(Build());

    [RelayCommand]
    private void Cancel() => CloseRequested?.Invoke(null);
}
