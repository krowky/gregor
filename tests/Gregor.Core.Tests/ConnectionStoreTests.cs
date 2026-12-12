using System.Text;
using Gregor.Core.Storage;
using Microsoft.Extensions.Time.Testing;

namespace Gregor.Core.Tests;

/// <summary>
/// Saved connections: random saves, edits, cleared passwords, deletes, a keychain that locks and unlocks, and the store
/// reopened, against a model. What is read back is what was saved, in order; a password that lives in the keychain is
/// never in the file and never lost because the keychain was locked while something else was saved; the keychain keeps
/// no secret of a deleted connection or a cleared password; the file is owner-only. A damaged file is moved aside,
/// never overwritten, and the store keeps working.
/// </summary>
public class ConnectionStoreTests
{
    /// <summary>An OS keychain: secrets by key, stored as "fake:&lt;key&gt;" in the file. Locked, every call fails.</summary>
    internal sealed class FakeKeychain : ISecretProtector
    {
        public Dictionary<string, string> Entries { get; } = [];
        public bool Locked { get; set; }

        public string Protect(string key, string plaintext)
        {
            if (Locked) throw new InvalidOperationException("keychain locked");
            Entries[key] = plaintext;
            return "fake:" + key;
        }

        public string Unprotect(string key, string stored)
        {
            if (!stored.StartsWith("fake:", StringComparison.Ordinal)) throw new FormatException("not a keychain reference");
            if (Locked) throw new InvalidOperationException("keychain locked");
            return Entries[stored["fake:".Length..]];
        }

        public void Remove(string key)
        {
            if (Locked) throw new InvalidOperationException("keychain locked");
            Entries.Remove(key);
        }
    }

    private static readonly Guid[] Ids = [.. Enumerable.Range(1, 4).Select(i => new Guid(i, 0, 0, new byte[8]))];

    // --- Generators ---

    /// <summary>Passwords, including ones that look like what protectors store ("keychain:…", "plain:…").</summary>
    private static readonly Gen<string?> Password = Gen.Frequency(
        (2, Gen.Const((string?)null)),
        (1, Gen.Const((string?)"")),
        (3, Gen.Int.Select(n => (string?)$"pw-{n:x8}")), // distinctive: must never show up in the file when in the keychain
        (2, Gen.OneOf(Gen.Const("keychain:x"), Gen.Const("secret-service:y"), Gen.Const("plain:z"), Gen.Const("dpapi:AAAA"), Gen.Const("fake:" + Ids[0] + "/sasl"))
            .Select(s => (string?)s)),
        (2, TestSupport.Unicode(1, 12, loneSurrogates: false).Select(s => (string?)("pw-" + s + "\n"))));

    private static readonly Gen<ClusterConnection> Connection = Gen.Select(
        Gen.Int[0, Ids.Length - 1], TestSupport.Unicode(1, 10, loneSurrogates: false), Gen.OneOf(Gen.Const("localhost:9092"), Gen.Const("a:1,b:2")),
        Gen.Enum<SecurityProtocolKind>(), Gen.Select(Gen.Enum<SaslMechanismKind>(), Gen.Bool, (m, has) => has ? m : (SaslMechanismKind?)null),
        Gen.Select(Password, Password, Gen.Bool), (id, name, servers, protocol, mechanism, passwords) => new ClusterConnection
        {
            Id = Ids[id], Name = name, BootstrapServers = servers, SecurityProtocol = protocol, SaslMechanism = mechanism,
            SaslUsername = passwords.Item1 is null ? null : "user", SaslPassword = passwords.Item1,
            SchemaRegistryUrl = passwords.Item3 ? "http://registry:8081" : null, SchemaRegistryUsername = passwords.Item2 is null ? null : "sr",
            SchemaRegistryPassword = passwords.Item2,
        });

    // --- Steps ---

    internal abstract record Step { internal abstract void Run(Scenario s); }

    internal sealed record Save(ClusterConnection Connection) : Step
    {
        internal override void Run(Scenario s)
        {
            s.Store.SaveAsync(Connection).GetAwaiter().GetResult();
            var index = s.Model.FindIndex(m => m.Connection.Id == Connection.Id);
            var saved = new Saved(Connection, Connection.SaslPassword is not null && s.HasKeychain && !s.Keychain.Locked,
                Connection.SchemaRegistryPassword is not null && s.HasKeychain && !s.Keychain.Locked);
            if (index >= 0) s.Model[index] = saved;
            else s.Model.Add(saved);
        }
        public override string ToString() => $"Save {Array.IndexOf(Ids, Connection.Id)}: sasl '{Connection.SaslPassword}', registry '{Connection.SchemaRegistryPassword}'";
    }

    /// <summary>
    /// Renames a connection as the editor does: loads it, then saves what was loaded. A password the locked keychain
    /// couldn't give back must survive that.
    /// </summary>
    internal sealed record Rename(int Index, string Name) : Step
    {
        internal override void Run(Scenario s)
        {
            var read = s.Store.GetAllAsync().GetAwaiter().GetResult().FirstOrDefault(c => c.Id == Ids[Index]);
            if (read is null) return;
            s.Store.SaveAsync(read with { Name = Name }).GetAwaiter().GetResult();

            var index = s.Model.FindIndex(m => m.Connection.Id == Ids[Index]);
            var before = s.Model[index];
            var toKeychain = s.HasKeychain && !s.Keychain.Locked;
            var (sasl, saslInKeychain) = read.SaslPassword is not null ? (read.SaslPassword, toKeychain)
                : read.SaslPasswordUnreadable ? (before.Connection.SaslPassword, before.SaslInKeychain) : (null, false);
            var (registry, registryInKeychain) = read.SchemaRegistryPassword is not null ? (read.SchemaRegistryPassword, toKeychain)
                : read.SchemaRegistryPasswordUnreadable ? (before.Connection.SchemaRegistryPassword, before.RegistryInKeychain) : (null, false);
            s.Model[index] = new Saved(before.Connection with { Name = Name, SaslPassword = sasl, SchemaRegistryPassword = registry },
                saslInKeychain && sasl is not null, registryInKeychain && registry is not null);
        }
    }

    internal sealed record Delete(int Index) : Step
    {
        internal override void Run(Scenario s)
        {
            s.Store.DeleteAsync(Ids[Index]).GetAwaiter().GetResult();
            s.Model.RemoveAll(m => m.Connection.Id == Ids[Index]);
        }
    }

    internal sealed record Lock : Step { internal override void Run(Scenario s) { if (s.HasKeychain) { s.Keychain.Locked = true; s.EverLocked = true; } } }
    internal sealed record Unlock : Step { internal override void Run(Scenario s) => s.Keychain.Locked = false; }
    internal sealed record Reopen : Step { internal override void Run(Scenario s) => s.Store = s.NewStore(); }

    private static readonly Gen<Step> AnyStep = Gen.Frequency(
        (6, Connection.Select(c => (Step)new Save(c))),
        (2, Gen.Int[0, Ids.Length - 1].Select(i => (Step)new Delete(i))),
        (2, Gen.Select(Gen.Int[0, Ids.Length - 1], Gen.OneOf(Gen.Const("renamed"), Gen.Const("prod")), (i, n) => (Step)new Rename(i, n))),
        (1, Gen.Const((Step)new Lock())),
        (2, Gen.Const((Step)new Unlock())),
        (1, Gen.Const((Step)new Reopen())));

    // --- Scenario ---

    /// <summary>A saved connection, and whether each password went to the keychain (rather than into the file).</summary>
    internal sealed record Saved(ClusterConnection Connection, bool SaslInKeychain, bool RegistryInKeychain);

    internal sealed class Scenario : IDisposable
    {
        private readonly string _dir = Directory.CreateTempSubdirectory("gregor-store-").FullName;
        public string Path => System.IO.Path.Combine(_dir, "connections.json");
        public FakeKeychain Keychain { get; } = new();
        public bool HasKeychain { get; }
        public bool EverLocked { get; set; }
        public List<Saved> Model { get; } = [];
        public JsonFileConnectionStore Store { get; set; }

        public Scenario(bool keychain)
        {
            HasKeychain = keychain;
            Store = NewStore();
        }

        public JsonFileConnectionStore NewStore() => new(HasKeychain ? new FallbackSecretProtector(Keychain) : new FilePermissionSecretProtector(),
            new FakeTimeProvider(new DateTimeOffset(2026, 12, 12, 12, 0, 0, TimeSpan.Zero)), Path);

        public void Check(string after)
        {
            var problems = new List<string>();
            var read = NewStore().GetAllAsync().GetAwaiter().GetResult();
            var expected = Model.Select(m => m.Connection with
            {
                // While the keychain is locked, its passwords can't be read: they come back empty and marked, not wrong.
                SaslPassword = Keychain.Locked && m.SaslInKeychain ? null : m.Connection.SaslPassword,
                SchemaRegistryPassword = Keychain.Locked && m.RegistryInKeychain ? null : m.Connection.SchemaRegistryPassword,
                SaslPasswordUnreadable = Keychain.Locked && m.SaslInKeychain,
                SchemaRegistryPasswordUnreadable = Keychain.Locked && m.RegistryInKeychain,
            }).ToList();
            if (!read.SequenceEqual(expected))
                problems.Add($"Read back\n    {string.Join("\n    ", read.Select(Show))}\n  expected\n    {string.Join("\n    ", expected.Select(Show))}");

            if (File.Exists(Path))
            {
                var text = File.ReadAllText(Path);
                // Passwords saved while the keychain was locked are in the file on purpose; another connection may share one.
                var inFile = Model.SelectMany(m => new[] { m.SaslInKeychain ? null : m.Connection.SaslPassword, m.RegistryInKeychain ? null : m.Connection.SchemaRegistryPassword })
                    .OfType<string>().ToHashSet();
                var inKeychain = Model.SelectMany(m => new[] { m.SaslInKeychain ? m.Connection.SaslPassword : null, m.RegistryInKeychain ? m.Connection.SchemaRegistryPassword : null })
                    .OfType<string>();
                foreach (var password in inKeychain.Where(p => p.StartsWith("pw-", StringComparison.Ordinal) && !inFile.Contains(p)))
                    if (text.Contains(Escaped(password))) problems.Add($"The file holds the keychain password '{password}'.");
                if (!OperatingSystem.IsWindows() && File.GetUnixFileMode(Path) != (UnixFileMode.UserRead | UnixFileMode.UserWrite))
                    problems.Add($"The file is {File.GetUnixFileMode(Path)}, not owner-only.");
            }
            if (File.Exists(Path + ".tmp")) problems.Add("A temporary file was left behind.");

            // Every secret in the keychain belongs to a saved password (unless a locked keychain couldn't be cleaned).
            if (HasKeychain && !EverLocked)
            {
                var live = Model.SelectMany(m => new[] { m.SaslInKeychain ? $"{m.Connection.Id}/sasl" : null, m.RegistryInKeychain ? $"{m.Connection.Id}/schema-registry" : null })
                    .OfType<string>().Order().ToList();
                var held = Keychain.Entries.Keys.Order().ToList();
                if (!held.SequenceEqual(live)) problems.Add($"The keychain holds [{string.Join(", ", held)}], expected [{string.Join(", ", live)}].");
            }

            if (problems.Count > 0) throw new Xunit.Sdk.XunitException($"After {after}:\n  " + string.Join("\n  ", problems));
        }

        private static string Escaped(string s) => System.Text.Json.JsonSerializer.Serialize(s)[1..^1];
        private static string Show(ClusterConnection c)
            => $"{Array.IndexOf(Ids, c.Id)} '{c.Name}' {c.SecurityProtocol} sasl '{c.SaslPassword}'{(c.SaslPasswordUnreadable ? " (unreadable)" : "")} "
               + $"registry '{c.SchemaRegistryPassword}'{(c.SchemaRegistryPasswordUnreadable ? " (unreadable)" : "")}";

        public void Dispose() => Directory.Delete(_dir, recursive: true);
    }

    private static void Run(bool keychain, Step[] steps)
    {
        using var s = new Scenario(keychain);
        s.Check("opening an empty store");
        foreach (var (step, i) in steps.Select((x, i) => (x, i)))
        {
            step.Run(s);
            s.Check($"step {i + 1}: {step}");
        }
    }

    private static string Print(Step[] steps) => "\n" + string.Join("\n", steps.Select((x, i) => $"{i + 1}. {x}"));

    [Fact]
    public void Connections_and_secrets_survive_any_sequence_of_edits_with_a_keychain()
        => AnyStep.Array[1, 25].Sample(steps => Run(true, steps), iter: 1_000, print: Print);

    [Fact]
    public void Connections_and_secrets_survive_any_sequence_of_edits_without_a_keychain()
        => AnyStep.Array[1, 25].Sample(steps => Run(false, steps), iter: 500, print: Print);

    // --- Regressions ---

    private static ClusterConnection Conn(int id, string? sasl, string? registry = null) => new()
    {
        Id = Ids[id], Name = $"c{id}", BootstrapServers = "localhost:9092", SaslUsername = "user", SaslPassword = sasl,
        SchemaRegistryUrl = registry is null ? null : "http://r:8081", SchemaRegistryPassword = registry,
    };

    [Fact]
    public void Saving_while_the_keychain_is_locked_does_not_erase_other_passwords()
        => Run(true, [new Save(Conn(0, "pw-first")), new Lock(), new Save(Conn(1, "pw-second")), new Unlock()]);

    [Fact]
    public void Renaming_a_connection_while_the_keychain_is_locked_keeps_its_password()
        => Run(true, [new Save(Conn(0, "pw-sasl", "pw-registry")), new Lock(), new Rename(0, "renamed"), new Unlock()]);

    [Fact]
    public void A_cleared_password_is_removed_from_the_keychain()
        => Run(true, [new Save(Conn(0, "pw-1", "pw-2")), new Save(Conn(0, null, null))]);

    [Fact]
    public void A_password_that_looks_like_a_keychain_reference_is_kept()
        => Run(true, [new Lock(), new Save(Conn(0, "fake:" + Ids[0] + "/sasl")), new Unlock(), new Save(Conn(1, "keychain:x"))]);

    [Fact]
    public void A_password_that_looks_like_a_keychain_reference_is_kept_without_a_keychain()
        => Run(false, [new Save(Conn(0, "fake:" + Ids[0] + "/sasl")), new Save(Conn(1, "plain:x"))]);

    [Fact]
    public void An_edited_connection_keeps_its_place()
        => Run(true, [new Save(Conn(0, null)), new Save(Conn(1, null)), new Save(Conn(0, "pw-new"))]);

    // --- Damaged files ---

    // "\n" whatever the checkout's line endings (Windows checks out CRLF), so the Replace calls below damage it.
    private static readonly string ValidFile = """
        [
          { "Id": "00000001-0000-0000-0000-000000000000", "Name": "local", "BootstrapServers": "localhost:9092", "SecurityProtocol": "Plaintext" }
        ]
        """.ReplaceLineEndings("\n");

    private static readonly Gen<byte[]> Damaged = Gen.OneOf(
        Gen.Int[1, ValidFile.Length - 2].Select(n => Encoding.UTF8.GetBytes(ValidFile[..n])), // cut off while being written by hand
        Gen.Byte.Array[1, 40].Where(b => b[0] is not ((byte)'[' or (byte)' ' or (byte)'\n')),
        Gen.OneOf(Gen.Const("{}"), Gen.Const("[null]"), Gen.Const(ValidFile.Replace("}\n]", "}, null\n]")), Gen.Const("null"), Gen.Const("\"text\""), Gen.Const("[1, 2]"),
                Gen.Const("""[{ "Name": "no servers" }]"""),
                Gen.Const("""[{ "Id": "not-a-guid", "Name": "a", "BootstrapServers": "b" }]"""),
                Gen.Const("""[{ "Name": "a", "BootstrapServers": "b", "SecurityProtocol": "Carrier pigeon" }]"""),
                Gen.Const(ValidFile.Replace("]", "]]")))
            .Select(Encoding.UTF8.GetBytes));

    [Fact]
    public void A_damaged_file_is_moved_aside_and_the_store_keeps_working()
        => Damaged.Sample(bytes =>
        {
            using var s = new Scenario(keychain: false);
            File.WriteAllBytes(s.Path, bytes);
            Assert.Empty(s.Store.GetAllAsync().GetAwaiter().GetResult());
            var aside = Assert.Single(Directory.GetFiles(Path.GetDirectoryName(s.Path)!, "connections.json.unreadable-*"));
            Assert.Equal(bytes, File.ReadAllBytes(aside));

            s.Store.SaveAsync(Conn(2, "pw-x")).GetAwaiter().GetResult();
            Assert.Equal([Conn(2, "pw-x")], s.Store.GetAllAsync().GetAwaiter().GetResult());
            Assert.Equal(bytes, File.ReadAllBytes(aside)); // still there, untouched
        }, iter: 300, threads: 1);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_password_written_by_hand_reads_as_unreadable_not_as_itself(bool keychain)
    {
        var ct = TestContext.Current.CancellationToken;
        using var s = new Scenario(keychain);
        await File.WriteAllTextAsync(s.Path, """[{ "Name": "by hand", "BootstrapServers": "b:1", "SaslPassword": "hunter2" }]""", ct);
        var read = Assert.Single(await s.Store.GetAllAsync(ct));
        Assert.Null(read.SaslPassword);
        Assert.True(read.SaslPasswordUnreadable);
    }

    [Fact]
    public async Task A_connection_written_by_hand_without_an_id_keeps_the_one_it_gets()
    {
        var ct = TestContext.Current.CancellationToken;
        using var s = new Scenario(keychain: false);
        await File.WriteAllTextAsync(s.Path, """[{ "Name": "by hand", "BootstrapServers": "localhost:9092" }]""", ct);
        var first = Assert.Single(await s.Store.GetAllAsync(ct));
        var again = Assert.Single(await s.NewStore().GetAllAsync(ct));
        Assert.Equal(first.Id, again.Id);
        Assert.NotNull(await s.Store.GetAsync(first.Id, ct));
    }

    [Fact]
    public async Task A_missing_config_folder_is_created_on_the_first_save()
    {
        var ct = TestContext.Current.CancellationToken;
        var dir = Directory.CreateTempSubdirectory("gregor-store-").FullName;
        try
        {
            var path = Path.Combine(dir, "not", "yet", "connections.json");
            var store = new JsonFileConnectionStore(new FilePermissionSecretProtector(), new FakeTimeProvider(), path);
            Assert.Empty(await store.GetAllAsync(ct));
            await store.SaveAsync(Conn(0, "pw"), ct);
            Assert.Equal([Conn(0, "pw")], await store.GetAllAsync(ct));
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task A_save_interrupted_earlier_does_not_block_saving()
    {
        // A crash while writing leaves connections.json.tmp behind.
        var ct = TestContext.Current.CancellationToken;
        using var s = new Scenario(keychain: false);
        await File.WriteAllTextAsync(s.Path + ".tmp", "[{ \"Name\": \"half wri", ct);
        await s.Store.SaveAsync(Conn(0, "pw"), ct);
        Assert.Equal([Conn(0, "pw")], await s.NewStore().GetAllAsync(ct));
        Assert.False(File.Exists(s.Path + ".tmp"));
    }

    [Fact]
    public async Task Asking_for_a_connection_that_is_not_there_gives_null()
    {
        var ct = TestContext.Current.CancellationToken;
        using var s = new Scenario(keychain: false);
        Assert.Null(await s.Store.GetAsync(Ids[0], ct));
        await s.Store.SaveAsync(Conn(1, null), ct);
        Assert.Null(await s.Store.GetAsync(Ids[0], ct));
        Assert.Equal(Conn(1, null), await s.Store.GetAsync(Ids[1], ct));
    }
}
