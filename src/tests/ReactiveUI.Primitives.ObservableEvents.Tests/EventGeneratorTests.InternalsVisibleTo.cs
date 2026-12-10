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

/// <summary>Verifies two assemblies that both use the generator compile when one grants the other its internals.</summary>
public sealed partial class EventGeneratorTests
{
    /// <summary>The number of activation types the generator marks as embedded.</summary>
    private const int EmbeddedActivationTypes = 3;

    /// <summary>The post-initialization files: the embedded attribute definition and the activation API.</summary>
    private const int PostInitializationFileCount = 2;

    /// <summary>The assembly that grants its internals.</summary>
    private const string LibraryAssemblyName = "EventsLibrary";

    /// <summary>The assembly that is granted the library's internals.</summary>
    private const string ConsumerAssemblyName = "EventsConsumer";

    /// <summary>
    /// Verifies the consumer binds <c>Events()</c> and the request attribute to its own generated copies, not the
    /// library's, when the library grants it <c>InternalsVisibleTo</c>.
    /// </summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    [RequiresAssemblyFiles]
    public async Task EventGeneratorCompilesAcrossInternalsVisibleTo()
    {
        const string LibrarySource = """
            using ReactiveUI.Primitives.ObservableEvents;

            [assembly: System.Runtime.CompilerServices.InternalsVisibleTo("EventsConsumer")]
            [assembly: GenerateStaticEventObservables(typeof(Library.Clock))]

            namespace Library
            {
                public sealed class Widget
                {
                    public event System.Action? Changed;
                }

                public static class Clock
                {
                    public static event System.Action? Ticked;
                }

                internal static class LibraryUse
                {
                    internal static object Watch(Widget widget) => widget.Events().Changed;
                }
            }
            """;
        const string ConsumerSource = """
            using ReactiveUI.Primitives.ObservableEvents;

            [assembly: GenerateStaticEventObservables(typeof(Library.Clock))]

            namespace Consumer
            {
                internal static class ConsumerUse
                {
                    internal static object Watch(Library.Widget widget) => widget.Events().Changed;
                }
            }
            """;

        var library = CompileWithGenerator(LibraryAssemblyName, LibrarySource, []);
        await Assert.That(library.Errors).IsEmpty();

        await using var image = new MemoryStream();
        var emitted = library.Compilation.Emit(image);
        await Assert.That(emitted.Success).IsTrue();

        var consumer = CompileWithGenerator(
            ConsumerAssemblyName,
            ConsumerSource,
            [MetadataReference.CreateFromImage(image.ToArray())]);

        await Assert.That(consumer.Errors).IsEmpty();
    }

    /// <summary>Compiles one assembly with the generator applied.</summary>
    /// <param name="assemblyName">The assembly name.</param>
    /// <param name="source">The assembly's source.</param>
    /// <param name="extraReferences">References beyond the lean provider set.</param>
    /// <returns>The compilation with generated sources, and its errors.</returns>
    [RequiresAssemblyFiles("Calls System.Reflection.Assembly.Location")]
    private static (Compilation Compilation, ImmutableArray<Diagnostic> Errors) CompileWithGenerator(
        string assemblyName,
        string source,
        MetadataReference[] extraReferences)
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var references = CreateReferences(ProviderMode.Lean, []);
        references.AddRange(extraReferences);
        var compilation = CSharpCompilation.Create(
            assemblyName,
            [CSharpSyntaxTree.ParseText(source, parseOptions)],
            references,
            new(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
        _ = CSharpGeneratorDriver.Create([new EventGenerator().AsSourceGenerator()], parseOptions: parseOptions)
            .RunGeneratorsAndUpdateCompilation(compilation, out var updated, out _);
        var errors = updated.GetDiagnostics()
            .Where(static diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)
            .ToImmutableArray();
        return (updated, errors);
    }
}
