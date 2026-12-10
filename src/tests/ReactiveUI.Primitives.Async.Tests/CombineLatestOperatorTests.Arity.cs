// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.ArityOperators;
using ReactiveUI.Primitives.Async.Signals;
using AsyncArityOperator = ReactiveUI.Primitives.ArityOperators.ArityOperator<ReactiveUI.Primitives.Async.IObservableAsync<int>>;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>
/// Runs every async <c>CombineLatest</c> and <c>SyncLatest</c> overload through the same checks. The overloads come
/// from the generated <see cref="ArityOperatorTable"/>, so a new arity joins these tests on the next build.
/// </summary>
public partial class CombineLatestOperatorTests
{
    /// <summary>The most values the error property sends before a source fails.</summary>
    private const int MaxValuesBeforeError = 16;

    /// <summary>How many times its first value a source sends when it sends again.</summary>
    private const int ResendMultiplier = 3;

    /// <summary>The message of the failure a source ends with.</summary>
    private const string SourceFailedMessage = "source failed";

    /// <summary>The values emitted once every source has a value and one source then sends again.</summary>
    private const int ValuesAfterResend = 2;

    /// <summary>Gets every async arity-based overload, as test data.</summary>
    /// <returns>One factory per overload.</returns>
    public static IEnumerable<Func<AsyncArityOperator>> ArityOperators()
    {
        foreach (var entry in ArityOperatorTable.ObservableAsync)
        {
            yield return () => entry;
        }
    }

    /// <summary>Gets every async arity-based overload paired with each of its source positions, as test data.</summary>
    /// <returns>One factory per overload and position.</returns>
    public static IEnumerable<Func<(AsyncArityOperator Entry, int Source)>> ArityOperatorPositions()
    {
        foreach (var entry in ArityOperatorTable.ObservableAsync)
        {
            for (var source = 0; source < entry.Arity; source++)
            {
                var current = (entry, source);
                yield return () => current;
            }
        }
    }

    /// <summary>Verifies that every async family in the table runs without gaps from two sources up to the widest overload.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task EveryAsyncFamilyCoversEveryArityFromTwoToTheWidest()
    {
        const int MinArity = 2;
        const int MaxArity = 16;
        var families = ArityOperatorTable.ObservableAsync.GroupBy(static entry => entry.Name[..entry.Name.LastIndexOf(' ')]).ToList();

        await Assert.That(families).IsNotEmpty();
        foreach (var family in families)
        {
            var arities = family.Select(static entry => entry.Arity).Order().ToList();
            await Assert.That(arities[0]).IsEqualTo(MinArity).Because(family.Key);
            await Assert.That(arities[^1]).IsEqualTo(MaxArity).Because(family.Key);
            await Assert.That(arities.Count).IsEqualTo(MaxArity - MinArity + 1).Because(family.Key);
        }
    }

    /// <summary>
    /// Verifies that when any source sends a new value after every source has one, the combined sequence emits the
    /// combination with that source's new value.
    /// </summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source that sends again.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    public async Task WhenCombineLatestSourceSendsAgain_ThenTheNewCombinationIsEmitted(AsyncArityOperator entry, int source)
    {
        await using var harness = await ArityOperatorHarness.SubscribeAsync(entry);
        await harness.EmitFirstValuesAsync();

        var resent = ArityOperatorHarness.ValueOf(source) * ResendMultiplier;
        await harness.Sources[source].OnNextAsync(resent, CancellationToken.None);

        var expected = ArityOperatorHarness.SumOf(entry.Arity) - ArityOperatorHarness.ValueOf(source) + resent;
        await Assert.That(harness.Values).Count().IsEqualTo(ValuesAfterResend);
        await Assert.That(harness.Values[^1]).IsEqualTo(expected);
    }

    /// <summary>Verifies that when any source fails, the combined sequence fails with that source's error.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source that fails.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    public async Task WhenCombineLatestSourceFails_ThenTheCombinedSequenceFailsWithItsError(AsyncArityOperator entry, int source)
    {
        await using var harness = await ArityOperatorHarness.SubscribeAsync(entry);
        InvalidOperationException error = new(SourceFailedMessage);

        await harness.Sources[source].OnCompletedAsync(Result.Failure(error));
        var result = await harness.Completed;

        await Assert.That(result.Exception).IsSameReferenceAs(error);
    }

    /// <summary>Verifies that the combined sequence completes only once the last of its sources completes.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source that completes last.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenCombineLatestSourceCompletesLast_ThenTheCombinedSequenceCompletes(AsyncArityOperator entry, int source) =>
        AssertCompletesAfterTheLastAsync(entry, [.. Enumerable.Range(0, entry.Arity).Where(index => index != source), source]);

    /// <summary>Verifies that nothing is emitted while any one source has not sent a value.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source that stays silent.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    public async Task WhenCombineLatestSourceHasNoValue_ThenNothingIsEmitted(AsyncArityOperator entry, int source)
    {
        await using var harness = await ArityOperatorHarness.SubscribeAsync(entry);

        await harness.EmitFirstValuesAsync(skipped: source);

        await Assert.That(harness.Values).IsEmpty();
    }

    /// <summary>Verifies that every source sending a value emits the combination of all of them.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperators))]
    public async Task WhenCombineLatestEverySourceSends_ThenTheCombinationIsEmitted(AsyncArityOperator entry)
    {
        await using var harness = await ArityOperatorHarness.SubscribeAsync(entry);

        await harness.EmitFirstValuesAsync();

        await Assert.That(harness.Values).Count().IsEqualTo(1);
        await Assert.That(harness.Values[0]).IsEqualTo(ArityOperatorHarness.SumOf(entry.Arity));
    }

    /// <summary>
    /// Verifies that a resumable error from any source is forwarded without ending the combined sequence, which keeps
    /// combining values afterwards.
    /// </summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source that sends the error.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    public async Task WhenCombineLatestSourceSendsAResumableError_ThenItIsForwardedAndValuesKeepFlowing(AsyncArityOperator entry, int source)
    {
        await using var harness = await ArityOperatorHarness.SubscribeAsync(entry);
        InvalidOperationException error = new("resumable");

        await harness.Sources[source].OnErrorResumeAsync(error, CancellationToken.None);
        await harness.EmitFirstValuesAsync();

        await Assert.That(harness.Errors).Count().IsEqualTo(1);
        await Assert.That(harness.Errors[0]).IsSameReferenceAs(error);
        await Assert.That(harness.Values).Count().IsEqualTo(1);
        await Assert.That(harness.Completed.IsCompleted).IsFalse();
    }

    /// <summary>
    /// Verifies that once every other source has completed, they keep their last values, so the one source still
    /// running goes on emitting new combinations.
    /// </summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source still running.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    public async Task WhenOtherCombineLatestSourcesHaveCompleted_ThenTheRemainingSourceStillEmits(AsyncArityOperator entry, int source)
    {
        await using var harness = await ArityOperatorHarness.SubscribeAsync(entry);
        await harness.EmitFirstValuesAsync();
        await harness.CompleteInOrderAsync(Enumerable.Range(0, entry.Arity).Where(index => index != source));

        var resent = ArityOperatorHarness.ValueOf(source) * ResendMultiplier;
        await harness.Sources[source].OnNextAsync(resent, CancellationToken.None);

        var expected = ArityOperatorHarness.SumOf(entry.Arity) - ArityOperatorHarness.ValueOf(source) + resent;
        await Assert.That(harness.Values[^1]).IsEqualTo(expected);
        await Assert.That(harness.Completed.IsCompleted).IsFalse();
    }

    /// <summary>Verifies that a failure from the last running source still fails the sequence after the others completed.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source that fails last.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    public async Task WhenOtherCombineLatestSourcesHaveCompleted_ThenAFailureStillFailsTheSequence(AsyncArityOperator entry, int source)
    {
        await using var harness = await ArityOperatorHarness.SubscribeAsync(entry);
        await harness.EmitFirstValuesAsync();
        await harness.CompleteInOrderAsync(Enumerable.Range(0, entry.Arity).Where(index => index != source));
        InvalidOperationException error = new(SourceFailedMessage);

        await harness.Sources[source].OnCompletedAsync(Result.Failure(error));
        var result = await harness.Completed;

        await Assert.That(result.Exception).IsSameReferenceAs(error);
    }

    /// <summary>Verifies that values and resumable errors sent after disposal are ignored, and that disposing twice is safe.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperators))]
    public async Task WhenCombineLatestIsDisposed_ThenLaterNotificationsAreIgnored(AsyncArityOperator entry)
    {
        var harness = await ArityOperatorHarness.SubscribeAsync(entry);
        await harness.EmitFirstValuesAsync();

        await harness.DisposeAsync();
        await harness.DisposeAsync();
        await harness.EmitFirstValuesAsync();
        foreach (var source in harness.Sources)
        {
            await source.OnErrorResumeAsync(new InvalidOperationException("after disposal"), CancellationToken.None);
        }

        await Assert.That(harness.Values).Count().IsEqualTo(1);
        await Assert.That(harness.Errors).IsEmpty();
    }

    /// <summary>Verifies that subscribing fails with the error a source throws while it is being subscribed.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperators))]
    public async Task WhenCombineLatestSourceThrowsOnSubscribe_ThenSubscribeRethrows(AsyncArityOperator entry)
    {
        var sources = new IObservableAsync<int>[entry.Arity];
        for (var index = 0; index < sources.Length - 1; index++)
        {
            sources[index] = Signal.Create<int>().Values;
        }

        sources[^1] = SignalAsync.Create<int>(static (_, _) => throw new InvalidOperationException("subscribe failed"));

        await Assert.That(async () => await entry.Combine(sources).SubscribeAsync(static (_, _) => default, null))
            .ThrowsExactly<InvalidOperationException>();
    }

    /// <summary>
    /// Verifies that once a source failure has started tearing the sequence down, a value from another source is not
    /// combined while the downstream completion is still running.
    /// </summary>
    /// <param name="entry">The overload under test.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperators))]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenCombineLatestFailsDuringCompletion_ThenLaterValuesAreNotCombined(AsyncArityOperator entry) =>
        AssertGuardedWhileCompletingAsync(entry, static source => source.EmitNext(1).AsTask());

    /// <summary>
    /// Verifies that once a source failure has started tearing the sequence down, a resumable error from another
    /// source is not forwarded while the downstream completion is still running.
    /// </summary>
    /// <param name="entry">The overload under test.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperators))]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenCombineLatestFailsDuringCompletion_ThenLaterResumableErrorsAreNotForwarded(AsyncArityOperator entry) =>
        AssertGuardedWhileCompletingAsync(entry, static source => source.EmitError(new InvalidOperationException("ignored")).AsTask());

    /// <summary>Verifies that the combined sequence fails with a source's error, whatever values arrived first.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenAnyCombineLatestSourceFailsAfterAnyValues_ThenTheCombinedSequenceFailsWithThatError() =>
        Gen.Int[0, ArityOperatorTable.ObservableAsync.Count - 1]
            .SelectMany(static index => Gen.Select(
                Gen.Const(index),
                Gen.Int[0, ArityOperatorTable.ObservableAsync[index].Arity - 1].Array[0, MaxValuesBeforeError],
                Gen.Int[0, ArityOperatorTable.ObservableAsync[index].Arity - 1]))
            .SampleAsync(static async (index, emitters, failing) =>
            {
                await using var harness = await ArityOperatorHarness.SubscribeAsync(ArityOperatorTable.ObservableAsync[index]);
                InvalidOperationException error = new(SourceFailedMessage);

                foreach (var emitter in emitters)
                {
                    await harness.Sources[emitter].OnNextAsync(emitter, CancellationToken.None);
                }

                await harness.Sources[failing].OnCompletedAsync(Result.Failure(error));
                var result = await harness.Completed;

                await Assert.That(result.Exception).IsSameReferenceAs(error);
            });

    /// <summary>Verifies that the combined sequence completes only after every source completes, in any order.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenCombineLatestSourcesCompleteInAnyOrder_ThenTheCombinedSequenceCompletesAfterTheLast() =>
        Gen.Int[0, ArityOperatorTable.ObservableAsync.Count - 1]
            .SelectMany(static index => Gen.Select(Gen.Const(index), Gen.Int.Array[ArityOperatorTable.ObservableAsync[index].Arity]))
            .SampleAsync(static (index, keys) =>
            {
                // Sorting the positions by random keys gives an unbiased completion order that shrinks toward 0..n-1.
                var order = Enumerable.Range(0, keys.Length).OrderBy(position => keys[position]).ThenBy(static position => position).ToArray();
                return AssertCompletesAfterTheLastAsync(ArityOperatorTable.ObservableAsync[index], order);
            });

    /// <summary>Sends every source a value, completes them in order and checks completion waits for the last.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="order">The source positions in the order they complete.</param>
    /// <returns>A task that finishes when the checks are done.</returns>
    private static async Task AssertCompletesAfterTheLastAsync(AsyncArityOperator entry, int[] order)
    {
        await using var harness = await ArityOperatorHarness.SubscribeAsync(entry);
        await harness.EmitFirstValuesAsync();

        await harness.CompleteInOrderAsync(order[..^1]);
        await Assert.That(harness.Completed.IsCompleted).IsFalse();

        await harness.CompleteInOrderAsync([order[^1]]);
        var result = await harness.Completed;
        await Assert.That(result.IsSuccess).IsTrue();
    }

    /// <summary>
    /// Fails the first source while the downstream completion is held open, sends <paramref name="late"/> from the
    /// second source, and checks nothing more reaches the observer.
    /// </summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="late">The notification the second source sends while the completion is held.</param>
    /// <returns>A task that finishes when the checks are done.</returns>
    private static async Task AssertGuardedWhileCompletingAsync(AsyncArityOperator entry, Func<DirectSource<int>, Task> late)
    {
        var sources = new DirectSource<int>[entry.Arity];
        var observables = new IObservableAsync<int>[entry.Arity];
        for (var index = 0; index < sources.Length; index++)
        {
            sources[index] = new();
            observables[index] = sources[index];
        }

        List<int> values = [];
        List<Exception> errors = [];
        TaskCompletionSource completionStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource allowCompletion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var subscription = await entry.Combine(observables).SubscribeAsync(
            (value, _) =>
            {
                values.Add(value);
                return default;
            },
            (error, _) =>
            {
                errors.Add(error);
                return default;
            },
            async _ =>
            {
                IgnoredResult.Of(completionStarted.TrySetResult());
                await allowCompletion.Task;
            });

        for (var index = 0; index < sources.Length; index++)
        {
            await sources[index].EmitNext(ArityOperatorHarness.ValueOf(index));
        }

        var failure = sources[0].Complete(Result.Failure(new InvalidOperationException(SourceFailedMessage)));
        await completionStarted.Task;

        await late(sources[1]);

        await Assert.That(values).Count().IsEqualTo(1);
        await Assert.That(errors).IsEmpty();

        _ = allowCompletion.TrySetResult();
        await failure;
    }
}
