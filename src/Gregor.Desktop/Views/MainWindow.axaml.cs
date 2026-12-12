using Avalonia;
using Avalonia.Controls;
using Avalonia.Input;
using Avalonia.VisualTree;
using CommunityToolkit.Mvvm.Input;
using Gregor.Desktop.ViewModels;

namespace Gregor.Desktop.Views;

public partial class MainWindow : Window
{
    public MainWindow()
    {
        InitializeComponent();
        DataContextChanged += (_, _) => SetupShortcuts();
    }

    private MainWindowViewModel? Vm => DataContext as MainWindowViewModel;

    /// <summary>Cmd on macOS, Ctrl elsewhere.</summary>
    private KeyModifiers Mod => Application.Current?.PlatformSettings?.HotkeyConfiguration.CommandModifiers ?? KeyModifiers.Control;

    private void SetupShortcuts()
    {
        KeyBindings.Clear();
        if (Vm is not { } vm) return;
        vm.ModifierLabel = Mod.HasFlag(KeyModifiers.Meta) ? "⌘" : "Ctrl";

        void Bind(Key key, KeyModifiers mods, Action action) =>
            KeyBindings.Add(new KeyBinding { Gesture = new KeyGesture(key, mods), Command = new RelayCommand(action) });
        void Run(System.Windows.Input.ICommand c) { if (c.CanExecute(null)) c.Execute(null); }

        Bind(Key.K, Mod, () => FocusNamed("TopicSearchBox"));
        Bind(Key.F, Mod, () => { vm.ShowMessagesCommand.Execute(null); FocusNamed("FilterBox"); });
        Bind(Key.Enter, Mod, () => Run(vm.Messages.BrowseCommand));
        Bind(Key.Escape, KeyModifiers.None, () => { if (vm.IsShortcutsOpen) vm.IsShortcutsOpen = false; else Run(vm.Messages.StopCommand); });
        Bind(Key.L, Mod, () => Run(vm.Messages.LoadOlderCommand));
        Bind(Key.C, Mod | KeyModifiers.Shift, () => Run(vm.Messages.CopyValueCommand));
        Bind(Key.R, Mod, () => Run(vm.Messages.ResendCommand));
        Bind(Key.P, Mod, () => Run(vm.Messages.ProduceCommand));
        Bind(Key.D1, Mod, () => vm.ShowMessagesCommand.Execute(null));
        Bind(Key.D2, Mod, () => vm.ShowGroupsCommand.Execute(null));
        Bind(Key.F5, KeyModifiers.None, () => vm.RefreshCommand.Execute(null));
        Bind(Key.F1, KeyModifiers.None, () => vm.IsShortcutsOpen = !vm.IsShortcutsOpen);
        Bind(Key.OemQuestion, Mod, () => vm.IsShortcutsOpen = !vm.IsShortcutsOpen);
    }

    private void OnOverlayPressed(object? sender, PointerPressedEventArgs e)
    {
        if (e.Source == sender && Vm is { } vm) vm.IsShortcutsOpen = false;
    }

    private void FocusNamed(string name)
    {
        var box = this.GetVisualDescendants().OfType<TextBox>().FirstOrDefault(t => t.Name == name && t.IsEffectivelyVisible);
        box?.Focus();
        box?.SelectAll();
    }
}
