// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Verifies the R3 bridge is written only when the referenced R3 types have every member it uses.</summary>
public partial class R3BridgeGeneratorTests
{
    /// <summary>The <c>Observer&lt;T&gt;</c> declaration in the stand-in R3.</summary>
    private const string ObserverDeclaration = "public abstract class Observer<T> : IDisposable";

    /// <summary>The stand-in <c>OnNextCore</c> declaration.</summary>
    private const string OnNextCoreDeclaration = "protected abstract void OnNextCore(T value);";

    /// <summary>The stand-in <c>OnErrorResumeCore</c> declaration.</summary>
    private const string OnErrorResumeCoreDeclaration = "protected abstract void OnErrorResumeCore(Exception error);";

    /// <summary>The stand-in <c>OnCompletedCore</c> declaration.</summary>
    private const string OnCompletedCoreDeclaration = "protected abstract void OnCompletedCore(Result result);";

    /// <summary>The stand-in <c>OnNext</c> declaration.</summary>
    private const string OnNextDeclaration = "public void OnNext(T value) => OnNextCore(value);";

    /// <summary>The stand-in <c>Dispose</c> declaration, after which a case adds a constructor.</summary>
    private const string DisposeDeclaration = "public void Dispose() { }";

    /// <summary>The stand-in <c>Observable&lt;T&gt;</c> declaration.</summary>
    private const string ObservableDeclaration = "public abstract class Observable<T>";

    /// <summary>The stand-in <c>Result</c> declaration.</summary>
    private const string ResultDeclaration = "public readonly struct Result";

    /// <summary>The stand-in <c>Result.Success</c> declaration.</summary>
    private const string SuccessDeclaration = "public static Result Success => default;";

    /// <summary>The stand-in <c>Result.IsFailure</c> declaration.</summary>
    private const string IsFailureDeclaration = "public bool IsFailure => Exception != null;";

    /// <summary>The stand-in <c>Result.Failure</c> declaration.</summary>
    private const string FailureDeclaration = "public static Result Failure(Exception exception) => new Result(exception);";

    /// <summary>The stand-in factory host declaration.</summary>
    private const string FactoryDeclaration = "public static class Observable";

    /// <summary>The start of the stand-in factory method.</summary>
    private const string CreateStart = "public static Observable<T> Create<T>(";

    /// <summary>The stand-in factory method's parameter list.</summary>
    private const string CreateParameters = "Create<T>(Func<Observer<T>, IDisposable> subscribe)";

    /// <summary>The whole stand-in factory method.</summary>
    private const string CreateDeclaration =
        "public static Observable<T> Create<T>(Func<Observer<T>, IDisposable> subscribe) => new DelegateObservable<T>(subscribe);";

    /// <summary>Gets edits to the stand-in R3 and whether the bridge is still written after them.</summary>
    /// <returns>One case per edit set.</returns>
    public static IEnumerable<R3ShapeCase> R3ShapeCases() =>
    [
        new("Success as a field", true, [new(SuccessDeclaration, "public static readonly Result Success = default;")]),
        new("Create with an optional parameter", true, [new(CreateParameters, "Create<T>(Func<Observer<T>, IDisposable> subscribe, bool rawObserver = false)")]),
        new(
            "Other Create overloads",
            true,
            [new(CreateStart, Lines("public static Observable<T> Create<T>() => null!;", "public static Observable<T> Create<T, TState>(TState state) => null!;", CreateStart))]),
        new("Virtual OnNextCore", true, [new(OnNextCoreDeclaration, "protected virtual void OnNextCore(T value) { }")]),
        new("Protected internal constructor", true, [new(DisposeDeclaration, Lines(DisposeDeclaration, "protected internal Observer() { }"))]),
        new("Public constructor", true, [new(DisposeDeclaration, Lines(DisposeDeclaration, "public Observer() { }"))]),
        new(
            "Base abstract members overridden",
            true,
            [
                new(
                    OnNextCoreDeclaration,
                    Lines(
                        "protected override void OnNextCore(T value) { }",
                        "private int _count;",
                        "public override int Count => _count;",
                        "public override event Action Changed { add { } remove { } }")),
                ObserverBase(OnNextCoreDeclaration, "public abstract int Count { get; }", "public abstract event Action Changed;"),
            ]),
        .. IncompatibleObserverCases(),
        .. IncompatibleResultCases(),
        .. IncompatibleFactoryCases(),
    ];

    /// <summary>
    /// Verifies the generator writes the R3 bridge only when the R3 types have every member it uses. An
    /// incompatible edit skips the bridge and reports one warning, with no compile error.
    /// </summary>
    /// <param name="testCase">The edits and whether the bridge is still written.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    [RequiresAssemblyFiles]
    [MethodDataSource(nameof(R3ShapeCases))]
    public async Task R3BridgeGeneratorChecksTheR3Shapes(R3ShapeCase testCase)
    {
        var shapes = ApplyEdits(R3ShapeSource, testCase.Edits);

        var (diagnostics, generatedSources) = RunGenerators(shapes);

        string[] expected = testCase.Emits ? [] : [IncompatibleLibraryDiagnosticId];
        await Assert.That(diagnostics.Select(static diagnostic => diagnostic.Id).SequenceEqual(expected)).IsTrue();
        await Assert.That(GeneratedBridgeTypeExists(generatedSources, R3BridgeName)).IsEqualTo(testCase.Emits);
    }

    /// <summary>Gets cases that change the observer or observable so the bridge cannot use them.</summary>
    /// <returns>The cases.</returns>
    private static R3ShapeCase[] IncompatibleObserverCases() =>
    [
        new(
            "Sealed override of OnNextCore",
            false,
            [new(OnNextCoreDeclaration, "protected sealed override void OnNextCore(T value) { }"), ObserverBase(OnNextCoreDeclaration)]),
        new("Base abstract member not overridden", false, [ObserverBase("protected abstract void OnExtraCore();")]),
        new("Extra abstract member", false, [new(OnCompletedCoreDeclaration, Lines(OnCompletedCoreDeclaration, "protected abstract void OnExtraCore();"))]),
        new("Non-virtual OnNextCore", false, [new(OnNextCoreDeclaration, "protected void OnNextCore(T value) { }")]),
        new("Public OnNextCore", false, [new(OnNextCoreDeclaration, "public virtual void OnNextCore(T value) { }")]),
        new("OnNextCore takes object", false, [new(OnNextCoreDeclaration, "protected abstract void OnNextCore(object value);")]),
        new("Non-virtual OnErrorResumeCore", false, [new(OnErrorResumeCoreDeclaration, "protected void OnErrorResumeCore(Exception error) { }")]),
        new("Non-virtual OnCompletedCore", false, [new(OnCompletedCoreDeclaration, "protected void OnCompletedCore(Result result) { }")]),
        new("OnErrorResume renamed", false, [new("public void OnErrorResume(", "public void OnFault(")]),
        new("OnCompleted renamed", false, [new("public void OnCompleted(", "public void OnDone(")]),
        new("Internal OnNext", false, [new(OnNextDeclaration, "internal void OnNext(T value) => OnNextCore(value);")]),
        new("Static OnNext", false, [new(OnNextDeclaration, "public static void OnNext(T value) { }")]),
        new("OnNext returns a value", false, [new(OnNextDeclaration, "public bool OnNext(T value) { OnNextCore(value); return true; }")]),
        new("Private protected constructor", false, [new(DisposeDeclaration, Lines(DisposeDeclaration, "private protected Observer() { }"))]),
        new("Constructor needs an argument", false, [new(DisposeDeclaration, Lines(DisposeDeclaration, "public Observer(int seed) { }"))]),
        new(
            "Sealed observer",
            false,
            [
                new(ObserverDeclaration, "public sealed class Observer<T> : IDisposable"),
                new(OnNextCoreDeclaration, "private void OnNextCore(T value) { }"),
                new(OnErrorResumeCoreDeclaration, "private void OnErrorResumeCore(Exception error) { }"),
                new(OnCompletedCoreDeclaration, "private void OnCompletedCore(Result result) { }"),
            ]),
        new(
            "Observable is an interface",
            false,
            [
                new(ObservableDeclaration, "public interface Observable<T>"),
                new("public abstract IDisposable Subscribe(Observer<T> observer);", "IDisposable Subscribe(Observer<T> observer);"),
                new("public override IDisposable Subscribe(", "public IDisposable Subscribe("),
            ]),
        new(
            "Every type internal",
            false,
            [
                new(ObservableDeclaration, "internal abstract class Observable<T>"),
                new("public abstract class Observer<T>", "internal abstract class Observer<T>"),
                new(ResultDeclaration, "internal readonly struct Result"),
                new(FactoryDeclaration, "internal static class Observable"),
            ]),
        new("Subscribe renamed", false, [new("IDisposable Subscribe(Observer<", "IDisposable Watch(Observer<")]),
    ];

    /// <summary>Gets cases that remove or change a <c>Result</c> member the bridge uses.</summary>
    /// <returns>The cases.</returns>
    private static R3ShapeCase[] IncompatibleResultCases() =>
    [
        new("Success renamed", false, [new(SuccessDeclaration, "public static Result Ok => default;")]),
        new("Instance Success", false, [new(SuccessDeclaration, "public Result Success => default;")]),
        new("Internal Success", false, [new(SuccessDeclaration, "internal static Result Success => default;")]),
        new("Write-only IsFailure", false, [new(IsFailureDeclaration, "public bool IsFailure { set { } }")]),
        new("IsFailure is an int", false, [new(IsFailureDeclaration, "public int IsFailure => Exception != null ? 1 : 0;")]),
        new(
            "Exception is a string",
            false,
            [
                new("private Result(Exception exception) => Exception = exception;", "private Result(Exception exception) { }"),
                new("public Exception Exception { get; }", "public string Exception => string.Empty;"),
            ]),
        new("Failure takes a string", false, [new(FailureDeclaration, "public static Result Failure(string message) => new Result(new Exception(message));")]),
        new("Failure returns nothing", false, [new(FailureDeclaration, "public static void Failure(Exception exception) { }")]),
        new("Failure takes two arguments", false, [new(FailureDeclaration, "public static Result Failure(Exception exception, int code) => new Result(exception);")]),
        new("Generic Failure", false, [new(FailureDeclaration, "public static Result Failure<TError>(Exception exception) => new Result(exception);")]),
        new("Failure takes an in argument", false, [new(FailureDeclaration, "public static Result Failure(in Exception exception) => new Result(exception);")]),
    ];

    /// <summary>Gets cases that remove or change the factory the bridge calls.</summary>
    /// <returns>The cases.</returns>
    private static R3ShapeCase[] IncompatibleFactoryCases() =>
    [
        new("Internal factory host", false, [new(FactoryDeclaration, "internal static class Observable")]),
        new("Internal Create", false, [new(CreateStart, "internal static Observable<T> Create<T>(")]),
        new(
            "Instance Create",
            false,
            [new(FactoryDeclaration, "public sealed class Observable"), new(CreateStart, "public Observable<T> Create<T>(")]),
        new("Create returns a disposable", false, [new(CreateDeclaration, "public static IDisposable Create<T>(Func<Observer<T>, IDisposable> subscribe) => null!;")]),
        new("Create callback returns object", false, [new(CreateDeclaration, "public static Observable<T> Create<T>(Func<Observer<T>, object> subscribe) => null!;")]),
        new("Create takes an in argument", false, [new(CreateParameters, "Create<T>(in Func<Observer<T>, IDisposable> subscribe)")]),
        new("Create needs a second argument", false, [new(CreateParameters, "Create<T>(Func<Observer<T>, IDisposable> subscribe, int required)")]),
    ];

    /// <summary>Joins source lines.</summary>
    /// <param name="lines">The lines.</param>
    /// <returns>The lines joined with line breaks.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static string Lines(params string[] lines) => string.Join('\n', lines);

    /// <summary>Writes an edit that moves <c>Observer&lt;T&gt;</c> onto a new abstract base class.</summary>
    /// <param name="baseMembers">The base class's members.</param>
    /// <returns>The edit.</returns>
    private static ShapeEdit ObserverBase(params string[] baseMembers) =>
        new(
            ObserverDeclaration,
            Lines(
                $"public abstract class ObserverBase<T> {{ {string.Join(' ', baseMembers)} }}",
                "public abstract class Observer<T> : ObserverBase<T>, IDisposable"));

    /// <summary>Applies edits in order.</summary>
    /// <param name="source">The source to edit.</param>
    /// <param name="edits">The edits.</param>
    /// <returns>The edited source.</returns>
    /// <exception cref="InvalidOperationException">An edit matched nothing, so the case no longer tests what it says.</exception>
    private static string ApplyEdits(string source, ShapeEdit[] edits)
    {
        foreach (var edit in edits)
        {
            var edited = source.Replace(edit.Original, edit.Replacement, StringComparison.Ordinal);
            if (string.Equals(edited, source, StringComparison.Ordinal))
            {
                throw new InvalidOperationException($"The edit '{edit.Original}' matched nothing.");
            }

            source = edited;
        }

        return source;
    }

    /// <summary>One replacement in the stand-in R3 source.</summary>
    /// <param name="Original">The text to replace.</param>
    /// <param name="Replacement">The new text.</param>
    public readonly record struct ShapeEdit(string Original, string Replacement);

    /// <summary>A named set of edits and whether the bridge is still written after them.</summary>
    /// <param name="Name">The case name shown in test output.</param>
    /// <param name="Emits">Whether the bridge is still written.</param>
    /// <param name="Edits">The edits, applied in order.</param>
    public sealed record R3ShapeCase(string Name, bool Emits, ShapeEdit[] Edits)
    {
        /// <inheritdoc/>
        public override string ToString() => Name;
    }
}
