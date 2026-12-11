// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

// The Windows targets use WPF, whose SDK leaves System.IO out of the implicit usings.
using MemoryStream = System.IO.MemoryStream;

namespace ReactiveUI.Primitives.ObservableEvents.Tests;

/// <summary>Verifies the generator only writes code against provider types shipped by their own assemblies.</summary>
public sealed partial class EventGeneratorTests
{
    /// <summary>A consumer asking for static event observables.</summary>
    private const string StaticRequestSource = """
        using ReactiveUI.Primitives.ObservableEvents;

        [assembly: GenerateStaticEventObservables(typeof(StaticHost))]

        public static class StaticHost
        {
            public static event System.Action<int>? Changed;
        }
        """;

    /// <summary>A library that declares every provider type under its real name, outside the assemblies that ship them.</summary>
    private const string LookAlikeProviderSource = """
        namespace ReactiveUI.Primitives.Signals
        {
            public static class Signal
            {
                public static System.IObservable<T> Create<T>(System.Func<System.IObserver<T>, System.IDisposable> subscribe) => null!;
            }
        }

        namespace ReactiveUI.Primitives.Disposables
        {
            public static class Scope
            {
                public static System.IDisposable Create(System.Action dispose) => null!;
            }
        }

        namespace ReactiveUI.Primitives
        {
            public readonly struct RxVoid
            {
            }
        }

        namespace System.Reactive
        {
            public readonly struct Unit
            {
            }
        }

        namespace System.Reactive.Linq
        {
            public static class Observable
            {
                public static System.IObservable<T> Create<T>(System.Func<System.IObserver<T>, System.IDisposable> subscribe) => null!;
            }
        }

        namespace System.Reactive.Disposables
        {
            public static class Disposable
            {
                public static System.IDisposable Create(System.Action dispose) => null!;
            }
        }
        """;

    /// <summary>
    /// Verifies a reference that only declares provider types under their real names is not trusted: the generator
    /// reports the missing provider and writes no code that would call into it.
    /// </summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    [RequiresAssemblyFiles]
    public async Task EventGeneratorIgnoresProviderTypesFromOtherAssemblies()
    {
        var lookAlike = await EmitLookAlikeProviderAsync();

        var (diagnostics, hintNames) = RunGeneratorWithReference(ProviderMode.None, lookAlike);

        await Assert.That(diagnostics.Any(IsDiagnostic(NoProviderDiagnosticId))).IsTrue();
        await Assert.That(Array.Exists(hintNames, static name => name.EndsWith(StaticHintSuffix, StringComparison.Ordinal))).IsFalse();
    }

    /// <summary>
    /// Verifies a look-alike type next to the real provider makes the provider name ambiguous, so the generator reports
    /// the missing provider instead of writing a name the consumer cannot bind.
    /// </summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    [RequiresAssemblyFiles]
    public async Task EventGeneratorTreatsAnAmbiguousProviderTypeAsMissing()
    {
        var lookAlike = await EmitLookAlikeProviderAsync();

        var (diagnostics, hintNames) = RunGeneratorWithReference(ProviderMode.Lean, lookAlike);

        await Assert.That(diagnostics.Any(IsDiagnostic(NoProviderDiagnosticId))).IsTrue();
        await Assert.That(Array.Exists(hintNames, static name => name.EndsWith(StaticHintSuffix, StringComparison.Ordinal))).IsFalse();
    }

    /// <summary>Compiles <see cref="LookAlikeProviderSource"/> into an assembly image.</summary>
    /// <returns>A reference to the emitted image.</returns>
    [RequiresAssemblyFiles("Calls System.Reflection.Assembly.Location")]
    private static async Task<MetadataReference> EmitLookAlikeProviderAsync()
    {
        var compilation = CSharpCompilation.Create(
            "LookAlikeProvider",
            [CSharpSyntaxTree.ParseText(LookAlikeProviderSource)],
            CreateReferences(ProviderMode.None, []),
            new(OutputKind.DynamicallyLinkedLibrary));
        await using var image = new MemoryStream();
        var emitted = compilation.Emit(image);
        await Assert.That(emitted.Success).IsTrue();
        return MetadataReference.CreateFromImage(image.ToArray());
    }

    /// <summary>Runs the generator over <see cref="StaticRequestSource"/> with one extra reference.</summary>
    /// <param name="providerMode">The real provider assemblies made visible to the consumer.</param>
    /// <param name="extraReference">The extra reference.</param>
    /// <returns>The generator diagnostics and the generated hint names.</returns>
    [RequiresAssemblyFiles("Calls System.Reflection.Assembly.Location")]
    private static (ImmutableArray<Diagnostic> Diagnostics, string[] HintNames) RunGeneratorWithReference(
        ProviderMode providerMode,
        MetadataReference extraReference)
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var references = CreateReferences(providerMode, []);
        references.Add(extraReference);
        var compilation = CSharpCompilation.Create(
            "LookAlikeConsumer",
            [CSharpSyntaxTree.ParseText(StaticRequestSource, parseOptions)],
            references,
            new(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
        var driver = CSharpGeneratorDriver.Create([new EventGenerator().AsSourceGenerator()], parseOptions: parseOptions)
            .RunGeneratorsAndUpdateCompilation(compilation, out _, out var diagnostics);
        string[] hintNames = [.. driver.GetRunResult().Results
            .SelectMany(static result => result.GeneratedSources)
            .Select(static generated => generated.HintName)];
        return (diagnostics, hintNames);
    }
}
