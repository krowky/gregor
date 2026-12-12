using Avalonia;
using Avalonia.Controls;
using Avalonia.Headless;
using Avalonia.Threading;
using Avalonia.Styling;
using Gregor.Core;
using Gregor.Desktop;
using Gregor.Desktop.ViewModels;
using Gregor.Desktop.Views;
using Microsoft.Extensions.DependencyInjection;

// Own config folder: never touches your real saved connections.
var cfg = Path.Combine(Path.GetTempPath(), "gregor-screenshots");
Directory.CreateDirectory(cfg);
Environment.SetEnvironmentVariable("GREGOR_CONFIG_DIR", cfg);
var outDir = Path.GetFullPath("screenshots");
Directory.CreateDirectory(outDir);
File.WriteAllText(Path.Combine(cfg, "connections.json"),
  """[{"Id":"11111111-1111-1111-1111-111111111111","Name":"local-dev","BootstrapServers":"localhost:9092","SecurityProtocol":"Plaintext","SchemaRegistryUrl":"http://localhost:8081"}]""");

AppBuilder.Configure<App>().UseSkia().WithInterFont()
  .UseHeadless(new AvaloniaHeadlessPlatformOptions { UseHeadlessDrawing = false })
  .SetupWithoutStarting();

void Pump(Func<bool> until, int ms = 20000)
{
    var sw = System.Diagnostics.Stopwatch.StartNew();
    while (!until() && sw.ElapsedMilliseconds < ms) { Dispatcher.UIThread.RunJobs(); AvaloniaHeadlessPlatform.ForceRenderTimerTick(); Thread.Sleep(15); }
    for (int i = 0; i < 12; i++) { Dispatcher.UIThread.RunJobs(); AvaloniaHeadlessPlatform.ForceRenderTimerTick(); Thread.Sleep(10); }
}
void Shot(Window w, string name) { Pump(() => false, 400); w.CaptureRenderedFrame()!.Save(Path.Combine(outDir, $"{name}.png")); Console.WriteLine($"shot {name}"); }

foreach (var theme in new[] { ThemeVariant.Dark, ThemeVariant.Light })
{
    Application.Current!.RequestedThemeVariant = theme;
    var t = theme == ThemeVariant.Dark ? "dark" : "light";
    var vm = App.Services.GetRequiredService<MainWindowViewModel>();
    var win = new MainWindow { DataContext = vm, Width = 1440, Height = 900 };
    App.MainWindowInstance = win;
    win.Show();
    _ = vm.InitializeAsync();
    Pump(() => vm.Topics.Count >= 2);
    Console.WriteLine($"{t}: {vm.ConnectionStatus}, topics: {string.Join(",", vm.Topics.Select(x => x.Name))}");

    // 1. Messages: orders, filter
    var m = vm.Messages;
    vm.SelectedTopic = vm.Topics.First(x => x.Name == "orders");
    Pump(() => m.HasTopic && !m.IsBrowsing && m.Messages.Count > 0);
    if (theme == ThemeVariant.Light) { m.SelectedMessage = m.Messages[2]; Shot(win, $"1-messages-{t}"); win.Close(); continue; }

    m.Filter = "value.status === 'FAILED' && headers.source === 'shop'";
    m.BrowseCommand.Execute(null);
    Pump(() => !m.IsBrowsing && m.Messages.Count > 0 && m.Summary.Contains("matches"));
    m.SelectedMessage = m.Messages[1];
    Shot(win, $"1-messages-filter-{t}");
    Console.WriteLine($"  summary: {m.Summary}, canLoadOlder={m.CanLoadOlder}");

    // 2. Load older
    m.Filter = null;
    m.Limit = 30;
    m.BrowseCommand.Execute(null);
    Pump(() => !m.IsBrowsing && m.Messages.Count == 30);
    m.LoadOlderCommand.Execute(null);
    Pump(() => !m.IsBrowsing && m.Messages.Count == 60);
    Console.WriteLine($"  after load older: {m.Messages.Count} msgs, {m.Summary}");
    m.Limit = 500;

    // 3. Filter error
    m.Filter = "value.status ===";
    Shot(win, $"2-filter-error-{t}");
    m.Filter = null;

    // A filter that never ends: the read stops after the per-message time limit, saying where.
    m.Filter = "value.status === 'FAILED' || (() => { while (true) {} })()";
    m.BrowseCommand.Execute(null);
    Pump(() => !m.IsBrowsing && m.Error is not null, 10000);
    Shot(win, $"2-filter-limit-{t}");
    Console.WriteLine($"  runaway filter: {m.Error}");
    m.Filter = null;

    // 4. Avro topic
    var avro = vm.Topics.First(x => x.Name.StartsWith("payments-avro"));
    vm.SelectedTopic = avro;
    Pump(() => !m.IsBrowsing && m.Messages.Count > 0 && m.Messages.All(x => x.Topic == avro.Name));
    m.SelectedMessage = m.Messages.First(x => x.Value.Format == PayloadFormat.Avro && x.Key.Display == "pay-3");
    Shot(win, $"3-avro-{t}");

    // 5. Consumer groups
    vm.ShowGroupsCommand.Execute(null);
    Pump(() => vm.Groups.HasSelection && !vm.Groups.IsLoading);
    Shot(win, $"4-groups-{t}");

    // 6. Browse unconsumed
    vm.Groups.Sections.First(s => s.Topic == "orders").BrowseUnconsumedCommand.Execute(null);
    Pump(() => vm.IsMessagesPage && m.UnconsumedBanner is not null && !m.IsBrowsing && m.Messages.Count > 0);
    m.SelectedMessage = m.Messages[0];
    Shot(win, $"5-unconsumed-{t}");
    Console.WriteLine($"  unconsumed: {m.Messages.Count} msgs, {m.Summary}");

    // 7. Dialogs
    var conn = vm.SelectedConnection!;
    var ce = App.Services.GetRequiredService<ConnectionEditorViewModel>();
    ce.Load(conn);
    var cd = new ConnectionDialog { DataContext = ce, Width = 560, Height = 640 };
    cd.Show();
    ce.TestCommand.Execute(null);
    Pump(() => !ce.IsTesting && ce.TestResult is not null && ce.TestResult != "Connecting…");
    Shot(cd, $"6-connection-{t}");
    cd.Close();

    // A saved SASL password the keychain couldn't give back (locked): kept unless typed again.
    var locked = App.Services.GetRequiredService<ConnectionEditorViewModel>();
    locked.Load(conn with { SecurityProtocol = SecurityProtocolKind.SaslSsl, SaslMechanism = SaslMechanismKind.ScramSha512, SaslUsername = "app", SaslPasswordUnreadable = true });
    var lockedDialog = new ConnectionDialog { DataContext = locked, Width = 560, Height = 760 };
    lockedDialog.Show();
    Shot(lockedDialog, $"6-connection-locked-{t}");
    lockedDialog.Close();

    vm.SelectedTopic = avro;
    Pump(() => !m.IsBrowsing && m.Messages.Count > 0 && m.Messages.All(x => x.Topic == avro.Name));
    var jsonMsg = m.Messages.First(x => x.Value.Format == PayloadFormat.Avro);
    var pvm = new ProduceViewModel(App.Services.GetRequiredService<IMessageProducer>(), App.Services.GetRequiredService<IMessageFilterFactory>(), conn, "orders");
    vm.SelectedTopic = vm.Topics.First(x => x.Name == "orders");
    Pump(() => !m.IsBrowsing && m.Messages.Count > 0 && m.Messages.All(x => x.Topic == "orders"));
    pvm.LoadFrom(m.Messages.First(x => x.Key.Display.StartsWith("order-")));
    pvm.Value = pvm.Value!.Replace("\"OK\"", "\"RETRY\"").Replace("\"FAILED\"", "\"RETRY\"");
    var pd = new ProduceDialog { DataContext = pvm, Width = 640, Height = 680 };
    pd.Show();
    Shot(pd, $"7-resend-edit-{t}");
    pvm.ReviewCommand.Execute(null);
    Shot(pd, $"8-resend-review-{t}");
    ProduceResult? sent = null; var closed = false;
    pvm.CloseRequested += r => { sent = r; closed = true; };
    pvm.SendCommand.Execute(null);
    Pump(() => closed || pvm.Error is not null);
    Console.WriteLine(sent is not null ? $"  re-send via dialog OK → {sent.Topic} p{sent.Partition}@{sent.Offset}" : $"  re-send FAILED: {pvm.Error}");
    pd.Close();

    // v2: Protobuf topic
    var proto = vm.Topics.First(x => x.Name.StartsWith("shipments-proto"));
    vm.SelectedTopic = proto;
    Pump(() => !m.IsBrowsing && m.Messages.Count > 0 && m.Messages.All(x => x.Topic == proto.Name));
    m.SelectedMessage = m.Messages.First(x => x.Key.Display == "sh-2");
    Shot(win, $"10-protobuf-{t}");

    // v2: keyboard — Ctrl/Cmd+K focuses topic search, F1 opens the cheat sheet, Esc closes it
    win.KeyPress(Avalonia.Input.Key.K, Avalonia.Input.RawInputModifiers.Control, Avalonia.Input.PhysicalKey.K, "k");
    Pump(() => false, 200);
    var focused = (win.FocusManager?.GetFocusedElement() as Control)?.Name;
    win.KeyPress(Avalonia.Input.Key.F1, Avalonia.Input.RawInputModifiers.None, Avalonia.Input.PhysicalKey.F1, null);
    Pump(() => vm.IsShortcutsOpen, 2000);
    Shot(win, $"11-shortcuts-{t}");
    win.KeyPress(Avalonia.Input.Key.Escape, Avalonia.Input.RawInputModifiers.None, Avalonia.Input.PhysicalKey.Escape, null);
    Pump(() => !vm.IsShortcutsOpen, 2000);
    Console.WriteLine($"  keyboard: Ctrl+K focused '{focused}', F1/Esc overlay closed={!vm.IsShortcutsOpen}");

    // v2: reset offsets dialog (preview, then apply + undo)
    var rvm = new ResetOffsetsViewModel(App.Services.GetRequiredService<IClusterService>(), App.Services.GetRequiredService<TimeProvider>(), conn, "billing-service", "orders", [0, 1, 2]);
    var rd = new ResetOffsetsDialog { DataContext = rvm, Width = 760, Height = 720 };
    rd.Show();
    _ = rvm.InitializeAsync();
    Pump(() => rvm.Preview is not null && !rvm.IsLoading);
    rvm.Strategy = ResetStrategy.ShiftBy; rvm.ShiftText = "-10";
    Pump(() => false, 600); Pump(() => !rvm.IsLoading && rvm.Rows.Count == 3 && rvm.Rows.Any(r => r.Delta == 10));
    rvm.ConfirmText = "billing-service";
    Shot(rd, $"12-reset-preview-{t}");
    rvm.ApplyCommand.Execute(null);
    Pump(() => rvm.IsDone || rvm.Error is not null);
    Shot(rd, $"13-reset-done-{t}");
    rvm.UndoCommand.Execute(null);
    Pump(() => !rvm.CanUndo || rvm.Error is not null);
    Console.WriteLine($"  reset: done={rvm.IsDone}, undo ok={!rvm.CanUndo}, error={rvm.Error}");
    rd.Close();

    // v2: editing an Avro value
    var avroEdit = new ProduceViewModel(App.Services.GetRequiredService<IMessageProducer>(), App.Services.GetRequiredService<IMessageFilterFactory>(), conn, avro.Name);
    vm.SelectedTopic = avro;
    Pump(() => !m.IsBrowsing && m.Messages.Count > 0 && m.Messages.All(x => x.Topic == avro.Name));
    avroEdit.LoadFrom(m.Messages.First(x => x.Value.Format == PayloadFormat.Avro && x.Value.Text.Contains("CZK")));
    avroEdit.Value = avroEdit.Value!.Replace("\"CZK\"", "\"USD\"");
    var ed = new ProduceDialog { DataContext = avroEdit, Width = 640, Height = 680 };
    ed.Show();
    avroEdit.ReviewCommand.Execute(null);
    avroEdit.SendCommand.Execute(null);
    Pump(() => avroEdit.Error is not null, 10000);
    Shot(ed, $"14-avro-edit-error-{t}");
    Console.WriteLine($"  avro edit error: {avroEdit.Error}");
    ed.Close();

    var avroResend = new ProduceViewModel(App.Services.GetRequiredService<IMessageProducer>(), App.Services.GetRequiredService<IMessageFilterFactory>(), conn, avro.Name);
    avroResend.LoadFrom(jsonMsg);
    var pd2 = new ProduceDialog { DataContext = avroResend, Width = 640, Height = 680 };
    pd2.Show();
    Shot(pd2, $"9-resend-avro-{t}");
    pd2.Close();

    // A plain-text value that starts like JSON: a warning, not an error, and it can still be reviewed and sent.
    var textProduce = new ProduceViewModel(App.Services.GetRequiredService<IMessageProducer>(), App.Services.GetRequiredService<IMessageFilterFactory>(), conn, "orders");
    textProduce.Key = "order-42";
    textProduce.Value = "[INFO] order 42 retried";
    textProduce.HeadersText = "trace: a\ntrace: b";
    var pd3 = new ProduceDialog { DataContext = textProduce, Width = 640, Height = 680 };
    pd3.Show();
    Shot(pd3, $"15-produce-text-warning-{t}");
    textProduce.ReviewCommand.Execute(null);
    Shot(pd3, $"16-produce-text-review-{t}");
    pd3.Close();
    win.Close();
}
