// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using CsCheck;
using Microsoft.CodeAnalysis;

namespace ReactiveUI.Primitives.ObservableEvents.Tests;

/// <summary>Checks source generation across language constructs and naming boundaries.</summary>
public sealed partial class EventGeneratorTests
{
    /// <summary>The number of generated compilations per test run.</summary>
    private const int CompilationCount = 24;

    /// <summary>One instance wrapper and one static wrapper are required for each sample.</summary>
    private const int ExpectedWrappers = 2;

    /// <summary>How many static host shapes the diagnostics property picks from.</summary>
    private const int HostShapes = 5;

    /// <summary>The static host shape with no events.</summary>
    private const int EmptyHostShape = 1;

    /// <summary>The static host shape whose event takes a by-reference parameter.</summary>
    private const int ByReferenceShape = 2;

    /// <summary>The static host shape whose event returns a value.</summary>
    private const int ReturningShape = 3;

    /// <summary>Generates identifiers that exercise escaping, Unicode, and case-sensitive member names.</summary>
    private static readonly Gen<string> EventNames = Gen.OneOf(Gen.Const("@class"), Gen.Const("Άλλαξε"), Gen.Const("changed"));

    /// <summary>Generates generic host constraints supported by the consumer compiler.</summary>
    private static readonly Gen<string> Constraints = Gen.OneOf(
        Gen.Const("class, new()"),
        Gen.Const("class?"),
        Gen.Const("struct"),
        Gen.Const("unmanaged"),
        Gen.Const("notnull"),
        Gen.Const("IComparable"));

    /// <summary>The generated observable members type-check, and independent runs emit the same hints and text.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [RequiresAssemblyFiles]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task RandomEventDeclarationsCompileAndGenerateDeterministically() =>
        Gen.Select(EventNames, Constraints, Gen.Bool, Gen.Bool).SampleAsync(
            static async (eventName, constraint, global, nested) =>
            {
                var source = MakeEventSource(eventName, constraint, global, nested);
                var first = RunGenerator(source, ProviderMode.Lean);
                var second = RunGenerator(source, ProviderMode.Lean);

                await Assert.That(first.Diagnostics.Where(static diagnostic => diagnostic.Severity >= DiagnosticSeverity.Warning)).IsEmpty();
                await Assert.That(first.Errors).IsEmpty();
                await Assert.That(first.GeneratedHintNames.Where(IsEventWrapperHint)).Count().IsEqualTo(ExpectedWrappers);
                await Assert.That(second.GeneratedHintNames.SequenceEqual(first.GeneratedHintNames)).IsTrue();
                await Assert.That(second.GeneratedText).IsEqualTo(first.GeneratedText);
            },
            iter: CompilationCount);

    /// <summary>
    /// For any static host shape and provider choice, the generator reports exactly the diagnostics that shape calls for:
    /// a missing provider, an event whose delegate cannot become an observable, and no usable events whenever the host
    /// ends up with none.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [RequiresAssemblyFiles]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task StaticHostShapesReportTheirDiagnostics() =>
        Gen.Select(Gen.Int[0, HostShapes - 1], Gen.Bool).SampleAsync(
            static async (shape, withProvider) =>
            {
                var result = RunGenerator(MakeStaticHostSource(shape), withProvider ? ProviderMode.Lean : ProviderMode.None);
                var ids = result.Diagnostics.Select(static diagnostic => diagnostic.Id).ToHashSet(StringComparer.Ordinal);

                await Assert.That(ids.Contains(NoProviderDiagnosticId)).IsEqualTo(!withProvider);
                await Assert.That(ids.Contains(NoEventsDiagnosticId)).IsEqualTo(withProvider && shape != 0);
                await Assert.That(ids.Contains(UnsupportedSignatureDiagnosticId)).IsEqualTo(withProvider && shape > EmptyHostShape);
            },
            iter: CompilationCount);

    /// <summary>Builds a static host request: zero has a supported event, one has no events, two to four have an unsupported event.</summary>
    /// <param name="shape">The host shape.</param>
    /// <returns>The C# source.</returns>
    private static string MakeStaticHostSource(int shape)
    {
        var member = shape switch
        {
            0 => "public static event System.Action<int>? Changed;",
            EmptyHostShape => string.Empty,
            ByReferenceShape => "public static event ByReference? Changed;",
            ReturningShape => "public static event Returning? Changed;",
            _ => "public static event Pointer? Changed;",
        };
        return $$"""
            #nullable enable
            using ReactiveUI.Primitives.ObservableEvents;

            [assembly: GenerateStaticEventObservables(typeof(StaticHost))]

            public delegate void ByReference(ref int value);
            public delegate int Returning();
            public unsafe delegate void Pointer(int* value);

            public static class StaticHost
            {
                {{member}}
            }
            """;
    }

    /// <summary>Builds a consumer that relies on both generated instance members and the static wrapper.</summary>
    /// <param name="eventName">A valid declaration token for the custom event.</param>
    /// <param name="constraint">A constraint on the generic instance host.</param>
    /// <param name="global">Whether to omit the namespace declaration.</param>
    /// <param name="nested">Whether to nest the instance host inside an outer type.</param>
    /// <returns>The C# consumer source.</returns>
    private static string MakeEventSource(string eventName, string constraint, bool global, bool nested)
    {
        var namespaceDeclaration = global ? string.Empty : "namespace Samples;";
        var staticHost = global ? "StaticHost" : "Samples.StaticHost";
        var openOuter = nested ? "public class Outer {" : string.Empty;
        var closeOuter = nested ? "}" : string.Empty;
        var hostType = nested ? "Outer.Host<T>" : "Host<T>";
        return $$"""
            #nullable enable
            using System;
            using ReactiveUI.Primitives.ObservableEvents;
            [assembly: GenerateStaticEventObservables(typeof({{staticHost}}))]
            {{namespaceDeclaration}}

            public delegate void Payload<T>(T value);

            {{openOuter}}
            public class Host<T> where T : {{constraint}}
            {
                public event Payload<T>? {{eventName}};
                public event EventHandler<EventArgs>? Changed;
            }
            {{closeOuter}}

            public static class StaticHost
            {
                public static event Action<int>? Global;
            }

            public static class Consumer
            {
                public static IObservable<T> Observe<T>({{hostType}} source)
                    where T : {{constraint}} => source.Events().{{eventName}};

                public static IObservable<EventArgs> ObserveChanged<T>({{hostType}} source)
                    where T : {{constraint}} => source.Events().Changed;

                public static IObservable<int> ObserveGlobal() => RxEvents.T10StaticHost6Global;
            }
            """;
    }
}
