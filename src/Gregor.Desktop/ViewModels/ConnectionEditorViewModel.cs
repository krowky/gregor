using System.ComponentModel;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;
using Gregor.Core;

namespace Gregor.Desktop.ViewModels;

public partial class ConnectionEditorViewModel : ObservableObject
{
    private readonly IClusterService _clusters;
    private Guid _id = Guid.NewGuid();
    // Saved passwords the store couldn't read (keychain locked): kept unless a new one is typed.
    private bool _saslPasswordUnreadable;
    private bool _schemaRegistryPasswordUnreadable;
    private bool _closed;

    public ConnectionEditorViewModel(IClusterService clusters)
    {
        _clusters = clusters;
        PropertyChanged += OnSettingChanged;
    }

    public event Action<ClusterConnection?>? CloseRequested;

    public IReadOnlyList<SecurityProtocolKind> SecurityProtocols { get; } = Enum.GetValues<SecurityProtocolKind>();
    public IReadOnlyList<SaslMechanismKind> SaslMechanisms { get; } = Enum.GetValues<SaslMechanismKind>();

    [ObservableProperty] private string _title = "Add connection";
    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(SaveCommand), nameof(TestCommand))] private string _name = "";
    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(SaveCommand), nameof(TestCommand))] private string _bootstrapServers = "";

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(UsesSasl), nameof(UnreadablePasswordWarning))]
    private SecurityProtocolKind _securityProtocol = SecurityProtocolKind.Plaintext;
    public bool UsesSasl => SecurityProtocol is SecurityProtocolKind.SaslPlaintext or SecurityProtocolKind.SaslSsl;

    [ObservableProperty] private SaslMechanismKind _saslMechanism = SaslMechanismKind.Plain;
    [ObservableProperty] private string? _saslUsername;
    [ObservableProperty][NotifyPropertyChangedFor(nameof(UnreadablePasswordWarning))] private string? _saslPassword;

    [ObservableProperty] private string? _schemaRegistryUrl;
    [ObservableProperty] private string? _schemaRegistryUsername;
    [ObservableProperty][NotifyPropertyChangedFor(nameof(UnreadablePasswordWarning))] private string? _schemaRegistryPassword;

    /// <summary>The result of the last test, for exactly the settings on screen; null once they change.</summary>
    [ObservableProperty] private string? _testResult;
    [ObservableProperty] private bool _testSucceeded;
    [ObservableProperty] private bool _isTesting;

    private bool KeepsSaslPassword => _saslPasswordUnreadable && UsesSasl && string.IsNullOrEmpty(SaslPassword);
    private bool KeepsSchemaRegistryPassword => _schemaRegistryPasswordUnreadable && string.IsNullOrWhiteSpace(SchemaRegistryPassword);

    public string? UnreadablePasswordWarning => KeepsSaslPassword || KeepsSchemaRegistryPassword
        ? "A saved password couldn't be read from the keychain (is it locked?). Leave the field empty to keep it, or type it again."
        : null;

    public void Load(ClusterConnection? existing)
    {
        if (existing is null) return;
        Title = "Edit connection";
        _id = existing.Id;
        _saslPasswordUnreadable = existing.SaslPasswordUnreadable;
        _schemaRegistryPasswordUnreadable = existing.SchemaRegistryPasswordUnreadable;
        Name = existing.Name;
        BootstrapServers = existing.BootstrapServers;
        SecurityProtocol = existing.SecurityProtocol;
        SaslMechanism = existing.SaslMechanism ?? SaslMechanismKind.Plain;
        SaslUsername = existing.SaslUsername;
        SaslPassword = existing.SaslPassword;
        SchemaRegistryUrl = existing.SchemaRegistryUrl;
        SchemaRegistryUsername = existing.SchemaRegistryUsername;
        SchemaRegistryPassword = existing.SchemaRegistryPassword;
        OnPropertyChanged(nameof(UnreadablePasswordWarning));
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
        SaslPassword = UsesSasl && !KeepsSaslPassword ? SaslPassword : null,
        SaslPasswordUnreadable = KeepsSaslPassword,
        SchemaRegistryUrl = string.IsNullOrWhiteSpace(SchemaRegistryUrl) ? null : SchemaRegistryUrl.Trim(),
        SchemaRegistryUsername = string.IsNullOrWhiteSpace(SchemaRegistryUsername) ? null : SchemaRegistryUsername,
        SchemaRegistryPassword = string.IsNullOrWhiteSpace(SchemaRegistryPassword) ? null : SchemaRegistryPassword,
        SchemaRegistryPasswordUnreadable = KeepsSchemaRegistryPassword,
    };

    // A test result only describes the settings it was run with: any change (other than the name) drops it, and stops
    // a test still running.
    private void OnSettingChanged(object? sender, PropertyChangedEventArgs e)
    {
        if (e.PropertyName is nameof(BootstrapServers) or nameof(SecurityProtocol) or nameof(SaslMechanism) or nameof(SaslUsername)
            or nameof(SaslPassword) or nameof(SchemaRegistryUrl) or nameof(SchemaRegistryUsername) or nameof(SchemaRegistryPassword))
        {
            TestCommand.Cancel();
            TestResult = null;
            TestSucceeded = false;
        }
    }

    [RelayCommand(CanExecute = nameof(IsValid))]
    private async Task TestAsync(CancellationToken ct)
    {
        IsTesting = true;
        TestSucceeded = false;
        TestResult = "Connecting…";
        try
        {
            var brokers = await _clusters.TestConnectionAsync(Build(), ct);
            if (ct.IsCancellationRequested) return; // answered just before the settings changed
            TestSucceeded = true;
            TestResult = $"Connected · {brokers} broker{(brokers == 1 ? "" : "s")}";
        }
        catch (Exception ex)
        {
            if (!ct.IsCancellationRequested) TestResult = $"Couldn't connect: {ex.Message}";
        }
        finally { IsTesting = false; }
    }

    [RelayCommand(CanExecute = nameof(IsValid))]
    private void Save() => Close(Build());

    [RelayCommand]
    private void Cancel() => Close(null);

    private void Close(ClusterConnection? result)
    {
        if (_closed) return;
        _closed = true;
        TestCommand.Cancel();
        CloseRequested?.Invoke(result);
    }
}
