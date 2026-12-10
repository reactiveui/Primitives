// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Core;
using ReactiveUI.Primitives.Signals;
using ReactiveUI.Primitives.Tests.Shared;

namespace ReactiveUI.Primitives.Tests;

/// <summary>
/// Properties for the public helpers that end a signal in a value, a task or a callback rather than another signal:
/// awaiting, task conversion, safe subscription, blocking enumeration, and the counting aggregators.
/// </summary>
public partial class SignalOperatorMixinsTests
{
    /// <summary>The most values in a generated list.</summary>
    private const int TerminalListLength = 8;

    /// <summary>For any non-empty list, awaiting the signal, running it, and converting it to a task all give the last value.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AwaitingASignalGivesItsLastValueForAnyValues() =>
        await Assert.That(static () => Gen.Int.Array[1, TerminalListLength].SampleAsync(static async values =>
        {
            var source = values.ToObservable();
            var awaited = await source;
            var run = await Signal.RunAsync(source);
            var task = await source.ToTask();
            var cancellable = await Signal.ToTask(source, CancellationToken.None);
            return awaited == values[^1] && run == values[^1] && task == values[^1] && cancellable == values[^1];
        })).ThrowsNothing();

    /// <summary>For any list, a blocking enumeration yields every value in order.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ToEnumerableYieldsEveryValueForAnyValues() =>
        await Assert.That(static () => Gen.Int.Array[0, TerminalListLength].Sample(static values =>
            values.ToObservable().ToEnumerable().SequenceEqual(values))).ThrowsNothing();

    /// <summary>
    /// For any list and any value the callback throws on, a safe subscription sees the values before the throw in
    /// order, receives the thrown error once, and completes only when nothing threw.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task SubscribeSafeRoutesCallbackErrorsForAnyValues() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, TerminalListLength], Gen.Int[-1, TerminalListLength])
            .Sample(static (values, throwAt) =>
                SubscribeSafeKeepsTheRules(values, throwAt, useStaticForm: false)
                && SubscribeSafeKeepsTheRules(values, throwAt, useStaticForm: true))).ThrowsNothing();

    /// <summary>For any values, optionally followed by an error, subscribing with no callbacks ignores the values and rethrows only the error.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task SubscribeWithoutCallbacksRethrowsOnlyTheErrorForAnyValues() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, TerminalListLength], Gen.Bool).Sample(static (values, fail) =>
        {
            InvalidOperationException error = new("Fuzzed subscribe failure");
            var source = fail ? values.ToObservable().Concat(Signal.Fail<int>(error)) : values.ToObservable();
            try
            {
                using var subscription = Witness.Subscribe(source);
                return !fail;
            }
            catch (InvalidOperationException thrown)
            {
                return fail && ReferenceEquals(thrown, error);
            }
        })).ThrowsNothing();

    /// <summary>For any list, the distinct-count aggregators count the distinct keys LINQ finds.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DistinctByAggregatorsCountTheDistinctKeysForAnyValues() =>
        await Assert.That(static () => Gen.Int.Array[0, TerminalListLength].Sample(static values =>
        {
            DistinctByCountAggregator<int, int> count = new(static v => v % FuzzProbe, null);
            DistinctByLongCountAggregator<int, int> longCount = new(static v => v % FuzzProbe, null);
            foreach (var value in values)
            {
                count = count.Add(value);
                longCount = longCount.Add(value);
            }

            var expected = values.DistinctBy(static v => v % FuzzProbe).Count();
            return count.Result == expected && longCount.Result == expected;
        })).ThrowsNothing();

    /// <summary>For any number of disposals, an observer handler removes its observer once and the signal stops delivering to it.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ObserverHandlerRemovesItsObserverOnceForAnyDisposals() =>
        await Assert.That(static () => Gen.Int[1, TerminalListLength].Sample(static disposals =>
        {
            AsyncSignal<int> signal = new();
            ProtocolWitness<int> witness = new();
            _ = signal.Subscribe(witness);
            ObserverHandler<int> handler = new(signal, witness);
            for (var index = 0; index < disposals; index++)
            {
                handler.Dispose();
            }

            signal.OnNext(FuzzFill);
            signal.OnCompleted();
            return witness.Values == 0 && witness.Terminals == 0 && !signal.HasObservers;
        })).ThrowsNothing();

    /// <summary>For any sender and arguments, event patterns built from the same parts are equal and hash alike.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task EventPatternsFromTheSamePartsAreEqualForAnyParts() =>
        await Assert.That(static () => Gen.Bool.Sample(static withSender =>
        {
            var sender = withSender ? new object() : null;
            EventPattern<EventArgs> first = new(sender, EventArgs.Empty);
            EventPattern<EventArgs> second = new(sender, EventArgs.Empty);
            EventPattern<EventArgs> other = new(withSender ? null : new object(), EventArgs.Empty);
            return first == second && first.Equals((object)second) && first.GetHashCode() == second.GetHashCode()
                && !first.Equals(other) && first != other;
        })).ThrowsNothing();

    /// <summary>Runs one safe subscription and checks it kept the rules.</summary>
    /// <param name="values">The values to send.</param>
    /// <param name="throwAt">The index whose callback throws; outside the list means none throws.</param>
    /// <param name="useStaticForm">Whether to call the static form instead of the extension form.</param>
    /// <returns>Whether the subscription kept the rules.</returns>
    private static bool SubscribeSafeKeepsTheRules(int[] values, int throwAt, bool useStaticForm)
    {
        List<int> seen = [];
        List<Exception> errors = [];
        var completed = 0;
        InvalidOperationException thrown = new("Fuzzed callback failure");
        void OnNext(int value)
        {
            if (seen.Count == throwAt)
            {
                throw thrown;
            }

            seen.Add(value);
        }

        var source = values.ToObservable();
        using var subscription = useStaticForm
            ? LinqExtensions.SubscribeSafe(source, OnNext, errors.Add, () => completed++)
            : source.SubscribeSafe(OnNext, errors.Add, () => completed++);
        var threw = throwAt >= 0 && throwAt < values.Length;
        var expectedSeen = threw ? values[..throwAt] : values;
        return seen.SequenceEqual(expectedSeen)
            && errors.Count == (threw ? 1 : 0)
            && (!threw || ReferenceEquals(errors[0], thrown))
            && completed == (threw ? 0 : 1);
    }
}
