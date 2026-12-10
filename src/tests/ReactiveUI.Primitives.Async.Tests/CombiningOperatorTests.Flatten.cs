// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Async.Disposables;
using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Runs Switch, Concat and Merge over a source of sources through the same failure and error checks.</summary>
public partial class CombiningOperatorTests
{
    /// <summary>The value an inner source sends after its resumable error.</summary>
    private const int FlattenInnerValue = 7;

    /// <summary>Gets the operators that flatten a source of sources.</summary>
    /// <returns>One factory per operator.</returns>
    public static IEnumerable<Func<FlattenOperator>> FlattenOperators()
    {
        FlattenOperator[] operators =
        [
            new("Switch", static outer => outer.Switch()),
            new("Concat", static outer => outer.Concat()),
            new("Merge", static outer => outer.Merge()),
            new("Merge with a concurrency limit", static outer => outer.Merge(1)),
        ];

        foreach (var entry in operators)
        {
            yield return () => entry;
        }
    }

    /// <summary>Verifies that the flattened sequence fails when the outer source fails.</summary>
    /// <param name="entry">The flatten operator.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(FlattenOperators))]
    public async Task WhenTheOuterSourceFails_ThenTheFlattenedSequenceFails(FlattenOperator entry)
    {
        var outer = Signal.Create<IObservableAsync<int>>();
        AsyncSignalRecorder recorder = new();
        await using var subscription = await recorder.SubscribeAsync(entry.Flatten(outer.Values));
        InvalidOperationException error = new("outer fail");

        await outer.OnCompletedAsync(Result.Failure(error));

        await Assert.That((await recorder.Completed).Exception).IsSameReferenceAs(error);
    }

    /// <summary>Verifies that the flattened sequence fails when an inner source fails, whether or not the outer source is still open.</summary>
    /// <param name="entry">The flatten operator.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(FlattenOperators))]
    public async Task WhenAnInnerSourceFails_ThenTheFlattenedSequenceFails(FlattenOperator entry)
    {
        InvalidOperationException error = new(InnerFailMessage);
        var outer = Signal.Create<IObservableAsync<int>>();
        AsyncSignalRecorder open = new();
        await using var openSubscription = await open.SubscribeAsync(entry.Flatten(outer.Values));
        AsyncSignalRecorder completed = new();
        await using var completedSubscription = await completed.SubscribeAsync(
            entry.Flatten(SignalAsync.Return(SignalAsync.Throw<int>(error))));

        await outer.OnNextAsync(SignalAsync.Throw<int>(error), CancellationToken.None);

        await Assert.That((await open.Completed).Exception).IsSameReferenceAs(error);
        await Assert.That((await completed.Completed).Exception).IsSameReferenceAs(error);
    }

    /// <summary>Verifies that the flattened sequence fails with the error an inner source throws while it is subscribed.</summary>
    /// <param name="entry">The flatten operator.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(FlattenOperators))]
    public async Task WhenAnInnerSourceThrowsOnSubscribe_ThenTheFlattenedSequenceFails(FlattenOperator entry)
    {
        InvalidOperationException error = new("inner subscribe fail");
        var throwingInner = SignalAsync.Create<int>((_, _) => ValueTask.FromException<IAsyncDisposable>(error));
        var outer = Signal.Create<IObservableAsync<int>>();
        AsyncSignalRecorder recorder = new();
        await using var subscription = await recorder.SubscribeAsync(entry.Flatten(outer.Values));

        await outer.OnNextAsync(throwingInner, CancellationToken.None);

        await Assert.That((await recorder.Completed).Exception).IsSameReferenceAs(error);
    }

    /// <summary>Verifies that a resumable error from the outer source is forwarded and the flattened sequence carries on.</summary>
    /// <param name="entry">The flatten operator.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(FlattenOperators))]
    public async Task WhenTheOuterSourceSendsAResumableError_ThenItIsForwarded(FlattenOperator entry)
    {
        var outer = Signal.Create<IObservableAsync<int>>();
        AsyncSignalRecorder recorder = new();
        await using var subscription = await recorder.SubscribeAsync(entry.Flatten(outer.Values));
        InvalidOperationException error = new(OuterWarningMessage);

        await outer.OnErrorResumeAsync(error, CancellationToken.None);
        await outer.OnNextAsync(SignalAsync.Return(FlattenInnerValue), CancellationToken.None);

        await Assert.That(recorder.Errors).Count().IsEqualTo(1);
        await Assert.That(recorder.Errors[0]).IsSameReferenceAs(error);
        await Assert.That(recorder.Values).Contains(FlattenInnerValue);
    }

    /// <summary>Verifies that a resumable error from an inner source is forwarded and the inner source's later values still arrive.</summary>
    /// <param name="entry">The flatten operator.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(FlattenOperators))]
    public async Task WhenAnInnerSourceSendsAResumableError_ThenItIsForwarded(FlattenOperator entry)
    {
        InvalidOperationException error = new(InnerWarningMessage);
        var inner = SignalAsync.Create<int>(async (observer, cancellationToken) =>
        {
            await observer.OnErrorResumeAsync(error, cancellationToken);
            await observer.OnNextAsync(FlattenInnerValue, cancellationToken);
            await observer.OnCompletedAsync(Result.Success);
            return DisposableAsync.Empty;
        });
        var outer = Signal.Create<IObservableAsync<int>>();
        AsyncSignalRecorder recorder = new();
        await using var subscription = await recorder.SubscribeAsync(entry.Flatten(outer.Values));

        await outer.OnNextAsync(inner, CancellationToken.None);

        await Assert.That(recorder.Errors).Count().IsEqualTo(1);
        await Assert.That(recorder.Errors[0]).IsSameReferenceAs(error);
        await Assert.That(recorder.Values).Contains(FlattenInnerValue);
    }
}
