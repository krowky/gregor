using System.Globalization;
using Avalonia.Data;
using Avalonia.Data.Converters;

namespace Gregor.Desktop.Converters;

/// <summary>Binds a ToggleButton/RadioButton to one enum value: checked when equal; checking sets the value.</summary>
public sealed class EnumEqualsConverter : IValueConverter
{
    public object? Convert(object? value, Type targetType, object? parameter, CultureInfo culture)
        => value is not null && parameter is not null && string.Equals(value.ToString(), parameter.ToString(), StringComparison.Ordinal);

    public object? ConvertBack(object? value, Type targetType, object? parameter, CultureInfo culture)
        => value is true && parameter is not null ? Enum.Parse(targetType, parameter.ToString()!) : BindingOperations.DoNothing;
}
