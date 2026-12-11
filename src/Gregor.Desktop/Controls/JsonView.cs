using System.Text;
using Avalonia;
using Avalonia.Controls;
using Avalonia.Controls.Documents;
using Avalonia.Media;

namespace Gregor.Desktop.Controls;

/// <summary>
/// Selectable, syntax-coloured view of a payload. JSON gets keys/strings/numbers/literals coloured from the theme
/// (G.JsonKey etc.); anything else is shown as plain text.
/// </summary>
public sealed class JsonView : SelectableTextBlock
{
    public static readonly StyledProperty<string?> SourceProperty =
        AvaloniaProperty.Register<JsonView, string?>(nameof(Source));

    public string? Source
    {
        get => GetValue(SourceProperty);
        set => SetValue(SourceProperty, value);
    }

    protected override Type StyleKeyOverride => typeof(SelectableTextBlock);

    protected override void OnPropertyChanged(AvaloniaPropertyChangedEventArgs change)
    {
        base.OnPropertyChanged(change);
        if (change.Property == SourceProperty) Rebuild();
    }

    protected override void OnAttachedToVisualTree(VisualTreeAttachmentEventArgs e)
    {
        base.OnAttachedToVisualTree(e);
        ActualThemeVariantChanged += (_, _) => Rebuild();
        Rebuild();
    }

    private void Rebuild()
    {
        var inlines = new InlineCollection();
        var text = Source ?? "";
        var trimmed = text.TrimStart();
        if (trimmed.Length == 0 || (trimmed[0] != '{' && trimmed[0] != '['))
        {
            inlines.Add(new Run(text));
            Inlines = inlines;
            return;
        }

        IBrush? key = Brush("G.JsonKey"), str = Brush("G.JsonString"), num = Brush("G.JsonNumber"), lit = Brush("G.JsonLiteral");
        int i = 0;
        var plain = new StringBuilder();
        void FlushPlain() { if (plain.Length > 0) { inlines.Add(new Run(plain.ToString())); plain.Clear(); } }

        while (i < text.Length)
        {
            var c = text[i];
            if (c == '"')
            {
                int start = i++;
                while (i < text.Length && text[i] != '"') { if (text[i] == '\\') i++; i++; }
                i = Math.Min(i + 1, text.Length);
                var token = text[start..i];
                // A string followed by ':' is a key.
                int j = i; while (j < text.Length && char.IsWhiteSpace(text[j])) j++;
                FlushPlain();
                inlines.Add(new Run(token) { Foreground = j < text.Length && text[j] == ':' ? key : str });
            }
            else if (c == '-' || char.IsDigit(c))
            {
                int start = i++;
                while (i < text.Length && (char.IsDigit(text[i]) || text[i] is '.' or 'e' or 'E' or '+' or '-')) i++;
                FlushPlain();
                inlines.Add(new Run(text[start..i]) { Foreground = num });
            }
            else if (Match(text, i, "true") || Match(text, i, "false") || Match(text, i, "null"))
            {
                var len = text[i] == 'f' ? 5 : 4;
                FlushPlain();
                inlines.Add(new Run(text.Substring(i, len)) { Foreground = lit });
                i += len;
            }
            else { plain.Append(c); i++; }
        }
        FlushPlain();
        Inlines = inlines;
    }

    private static bool Match(string s, int i, string word) => string.CompareOrdinal(s, i, word, 0, word.Length) == 0;

    private IBrush? Brush(string resourceKey)
        => this.TryFindResource(resourceKey, ActualThemeVariant, out var value) ? value as IBrush : null;
}
