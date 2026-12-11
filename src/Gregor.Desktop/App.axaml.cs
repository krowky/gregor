using Avalonia;
using Avalonia.Controls;
using Avalonia.Controls.ApplicationLifetimes;
using Avalonia.Markup.Xaml;
using Gregor.Core;
using Gregor.Desktop.Services;
using Gregor.Desktop.ViewModels;
using Gregor.Desktop.Views;
using Microsoft.Extensions.DependencyInjection;

namespace Gregor.Desktop;

public partial class App : Application
{
    public static IServiceProvider Services { get; private set; } = null!;

    /// <summary>The window dialogs are owned by (main window).</summary>
    public static Window? MainWindowInstance { get; set; }

    public override void Initialize() => AvaloniaXamlLoader.Load(this);

    public override void OnFrameworkInitializationCompleted()
    {
        Services = ConfigureServices(new ServiceCollection()).BuildServiceProvider();

        if (ApplicationLifetime is IClassicDesktopStyleApplicationLifetime desktop)
        {
            var vm = Services.GetRequiredService<MainWindowViewModel>();
            desktop.MainWindow = MainWindowInstance = new MainWindow { DataContext = vm };
            _ = vm.InitializeAsync();
        }

        base.OnFrameworkInitializationCompleted();
    }

    public static IServiceCollection ConfigureServices(IServiceCollection services)
    {
        services.AddGregorCore();          // same registration the web API uses
        services.AddSingleton<IDialogService>(sp => new AvaloniaDialogService(
            () => MainWindowInstance, () => sp.GetRequiredService<ConnectionEditorViewModel>()));
        services.AddTransient<ConnectionEditorViewModel>();
        services.AddTransient<MessagesViewModel>();
        services.AddTransient<ConsumerGroupsViewModel>();
        services.AddTransient<MainWindowViewModel>();
        return services;
    }
}
