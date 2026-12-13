using Avalonia.Controls;
using Avalonia.Input.Platform;
using Gregor.Core;
using Gregor.Desktop.ViewModels;
using Gregor.Desktop.Views;

namespace Gregor.Desktop.Services;

/// <summary>Dialogs and clipboard, behind an interface so ViewModels stay testable and UI-free.</summary>
public interface IDialogService
{
    Task<ClusterConnection?> EditConnectionAsync(ClusterConnection? existing);
    Task<ProduceResult?> ProduceAsync(ProduceViewModel vm);
    /// <returns>true when offsets were changed.</returns>
    Task<bool> ResetOffsetsAsync(ResetOffsetsViewModel vm);
    Task CopyTextAsync(string text);
}

public sealed class AvaloniaDialogService(Func<Window?> owner, Func<ConnectionEditorViewModel> connectionEditor) : IDialogService
{
    public async Task<ClusterConnection?> EditConnectionAsync(ClusterConnection? existing)
    {
        var vm = connectionEditor();
        vm.Load(existing);
        var dialog = new ConnectionDialog { DataContext = vm };
        vm.CloseRequested += result => dialog.Close(result);
        dialog.Closed += (_, _) => vm.TestCommand.Cancel(); // also when closed with the window's own button
        return owner() is { } w ? await dialog.ShowDialog<ClusterConnection?>(w) : null;
    }

    public async Task<ProduceResult?> ProduceAsync(ProduceViewModel vm)
    {
        var dialog = new ProduceDialog { DataContext = vm };
        vm.CloseRequested += result => dialog.Close(result);
        // The window's own close button too: closing during a send would hide whether the message went out.
        dialog.Closing += (_, e) => { if (vm.IsSending) e.Cancel = true; };
        return owner() is { } w ? await dialog.ShowDialog<ProduceResult?>(w) : null;
    }

    public async Task<bool> ResetOffsetsAsync(ResetOffsetsViewModel vm)
    {
        var dialog = new ResetOffsetsDialog { DataContext = vm };
        vm.CloseRequested += changed => dialog.Close(changed);
        // The window's own close button too: closing during Apply or Undo would lose its result and the Undo button.
        dialog.Closing += (_, e) => { if (!vm.CanClose) e.Cancel = true; };
        _ = vm.InitializeAsync();
        return owner() is { } w && await dialog.ShowDialog<bool>(w);
    }

    public async Task CopyTextAsync(string text)
    {
        if (owner() is { } w && TopLevel.GetTopLevel(w)?.Clipboard is { } clipboard)
            await clipboard.SetTextAsync(text);
    }
}
